"""Whether the work a graceful restart stopped is still owed a resume, what
the agent is told, and how the job leaves the thread's parked reports.

Every verdict reads the ledger: the anchor run the job names, the thread's
latest run, and the subagent tasks whose latest run a restart stopped.
"""

import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.llms.claude_code import COMPUTER_LOST
from src.server.contracts.status import (
    COMPUTER_WAIT_META,
    COMPUTER_WAIT_TTL,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
    RESTART_RESUME_TTL,
    RESUMED_LOST_META,
)
from src.server.database.runs.hook_jobs import AWAITED_COMPUTER_SINCE
from src.server.services.report_back import notify_turn, restart
from src.server.services.report_back.notify_turn import NotOwed
from src.server.services.runs.pending_input import PENDING_INPUT_KEY

_STATE = "src.server.database.runs.restart_resume.read_resume_state"
_TASKS = "src.server.database.runs.restart_resume.list_restart_stopped_tasks"
_LATEST = "src.server.database.runs.lifecycle.get_latest_attempt"
_UNSETTLED = "src.server.database.runs.restart_resume.has_unsettled_tasks"
_KEPT = "src.server.database.runs.resume_input.read"
_STARTED = datetime(2026, 1, 1, tzinfo=timezone.utc)
_TASK = {"task_id": "abc123", "subagent_type": "research", "description": "Pull  the\n10-K"}


def _job(*, age=timedelta(minutes=1)):
    return {
        "hook_outbox_id": "job-1",
        "attempts": 1,
        "conversation_thread_id": "thread-1",
        "created_at": datetime.now(timezone.utc) - age,
        "payload": {"run_id": "run-1"},
    }


def _state(
    *, latest="run-1", status="cancelled", no_turn=False, cancel_requested=timedelta(0), **meta
):
    return {
        "user_id": "u-1",
        "workspace_id": "ws-1",
        "no_turn": no_turn,
        "latest_run_id": latest,
        "status": status,
        "metadata": {RESTART_INTERRUPTED_META: True, **meta},
        "created_at": _STARTED,
        "cancel_requested_at": datetime.now(timezone.utc) - cancel_requested,
        "computer_id": "c-1",
    }


def _waited(ago=timedelta(0), *, tries=1, code="not_connected", computer_id="c-1"):
    """The metadata of a run whose turn waits for its computer since ``ago``."""
    return {
        RESTART_REASON_META: COMPUTER_LOST,
        COMPUTER_WAIT_META: {
            "since": (datetime.now(timezone.utc) - ago).isoformat(),
            "tries": tries, "code": code, "computer_id": computer_id,
        },
    }


async def _verdict(state, tasks=(), job=None, *, card_waits=False, unsettled=False, kept=None):
    with (
        patch(_KEPT, AsyncMock(return_value=kept)),
        patch(_STATE, AsyncMock(return_value=state)),
        patch(_TASKS, AsyncMock(return_value=list(tasks))),
        patch(_UNSETTLED, AsyncMock(return_value=unsettled)),
        patch.object(notify_turn, "_card_waits", AsyncMock(return_value=card_waits)),
    ):
        return await restart.resume_verdict(job or _job())


@pytest.mark.asyncio
async def test_an_interrupted_turn_is_resumed_in_a_hidden_turn():
    verdict = await _verdict(_state())
    assert isinstance(verdict, restart.OwedResume)
    assert (verdict.user_id, verdict.workspace_id) == ("u-1", "ws-1")
    assert verdict.interrupted and not verdict.tasks
    assert verdict.retry_run_id is None
    assert verdict.report_source is None


@pytest.mark.asyncio
async def test_input_that_never_reached_the_graph_runs_again():
    verdict = await _verdict(_state(**{PENDING_INPUT_KEY: {"checkpoint_id": "cp-1"}}))
    assert verdict.retry_run_id == "run-1"


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [{"resend": True}, {"context": True}])
async def test_input_only_the_client_holds_is_not_resumed(held):
    # /retry would refuse it for want of what the client held.
    verdict = await _verdict(_state(**{PENDING_INPUT_KEY: held}))
    assert isinstance(verdict, NotOwed)


_UNSENT = {PENDING_INPUT_KEY: {"context": True}}


@pytest.mark.asyncio
async def test_a_message_that_waited_runs_with_what_was_sent_beside_it():
    kept = {"additional_context": [{"type": "skills", "name": "dcf"}], "llm_model": "m-1"}
    verdict = await _verdict(_state(**_waited(timedelta(hours=5)), **_UNSENT), kept=kept)
    assert isinstance(verdict, restart.OwedResume) and verdict.computer_lost
    route, body = restart.resume_turn(verdict, "key-1")
    assert (route, body["run_id"], body["llm_model"]) == ("retry", "run-1", "m-1")
    own, notice = body["additional_context"]
    assert own == {"type": "skills", "name": "dcf"}
    assert notice["this_try"] is True
    assert "waited 5 h for the computer" in notice["content"]
    assert "asked before any order" in notice["content"]


@pytest.mark.asyncio
@pytest.mark.parametrize("unsent", [_UNSENT, {}], ids=["message", "paused_work"])
async def test_a_resume_names_the_wait_it_ends(unsent):
    """A stop may end the wait after this verdict: START asks by this name."""
    verdict = await _verdict(_state(**_waited(), **unsent), kept={})
    assert restart.resume_turn(verdict, "key")[1]["resumes_run_id"] == "run-1"
    # A deploy's stop is no wait.
    restarted = await _verdict(_state(**unsent), kept={})
    assert "resumes_run_id" not in restart.resume_turn(restarted, "key")[1]


@pytest.mark.asyncio
async def test_a_message_that_waited_a_moment_runs_with_no_word_about_it():
    verdict = await _verdict(_state(**_waited(timedelta(minutes=2)), **_UNSENT), kept={})
    assert "additional_context" not in restart.resume_turn(verdict, "key-1")[1]


@pytest.mark.asyncio
async def test_a_message_that_never_ran_may_wait_again_after_a_second_drop():
    state = _state(**_waited(tries=2), **_UNSENT, **{RESUMED_LOST_META: True})
    verdict = await _verdict(state, kept={})
    assert isinstance(verdict, restart.OwedResume) and verdict.retry_run_id == "run-1"


@pytest.mark.asyncio
async def test_a_turn_that_drops_a_second_time_once_begun_is_not_resumed():
    # Declined now, whatever the clock says of the machine's next try.
    state = _state(**_waited(tries=2, code="unreachable"), **{RESUMED_LOST_META: True})
    assert isinstance(await _verdict(state), NotOwed)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tries", "stopped_ago", "waits"),
    [
        (1, timedelta(0), (55, 60)),
        (1, timedelta(minutes=2), None),
        (3, timedelta(0), (235, 240)),
        (12, timedelta(0), (895, 900)),
    ],
    ids=["first", "due", "third", "never_longer_than_a_quarter_hour"],
)
async def test_a_machine_that_cannot_say_it_is_back_is_tried_less_and_less(
    tries, stopped_ago, waits
):
    state = _state(
        cancel_requested=stopped_ago, **_waited(tries=tries, code="unreachable"), **_UNSENT
    )
    verdict = await _verdict(state, kept={})
    if waits is None:
        assert isinstance(verdict, restart.OwedResume)
    else:
        assert isinstance(verdict, notify_turn.NotYet)
        assert waits[0] <= verdict.wait_s <= waits[1]


@pytest.mark.asyncio
async def test_an_answer_without_the_computer_does_not_wait_for_the_clock():
    job = _job()
    job["payload"]["without_computer"] = True
    unsent = await _verdict(
        _state(**_waited(code="unreachable"), **_UNSENT), kept={}, job=job
    )
    route, body = restart.resume_turn(unsent, "key-1")
    assert route == "retry" and body["without_computer"] is True
    assert "answer now without it" in body["additional_context"][-1]["content"]
    begun = await _verdict(_state(**_waited(code="unreachable")), job=job)
    assert "without it" in begun.message(steered=False)
    assert restart.resume_turn(begun, "key-1")[1]["without_computer"] is True


@pytest.mark.asyncio
async def test_a_turn_whose_workspace_moved_meanwhile_is_told_its_files_are_a_backup():
    verdict = await _verdict(_state(**_waited(computer_id="c-old")))
    assert verdict.moved and "restored from its last backup" in verdict.message(steered=False)


@pytest.mark.asyncio
async def test_a_turn_the_user_stopped_offers_back_none_of_its_subagents():
    # A user's stop leaves no restart stamp.
    stopped = _state(cancelled_by_user=True)
    stopped["metadata"].pop(RESTART_INTERRUPTED_META)
    own = {**_TASK, "parent_run_id": "run-1"}
    assert isinstance(await _verdict(stopped, tasks=[own]), NotOwed)
    # A subagent an earlier turn left running is not the stop's to end.
    earlier = {**_TASK, "parent_run_id": "run-0"}
    verdict = await _verdict(stopped, tasks=[own, earlier])
    assert not verdict.interrupted
    assert [task.task_id for task in verdict.tasks] == ["abc123"]
    assert len(verdict.tasks) == 1


@pytest.mark.asyncio
async def test_a_thread_waiting_on_a_card_is_left_to_the_user():
    assert isinstance(await _verdict(_state(), card_waits=True), NotOwed)
    state = _state(status="interrupted")
    assert isinstance(await _verdict(state, tasks=[_TASK]), NotOwed)


@pytest.mark.asyncio
async def test_subagents_a_finished_turn_left_running_are_offered_back():
    state = _state(status="completed")
    state["metadata"] = {}
    verdict = await _verdict(state, tasks=[{**_TASK, "parent_run_id": "run-0"}])
    assert not verdict.interrupted
    assert verdict.tasks == (restart.StoppedTask(**_TASK),)


@pytest.mark.asyncio
async def test_a_run_not_ended_yet_is_asked_about_again():
    # Its finalize writes this same job, which an ack now would drop.
    verdict = await _verdict(_state(status="in_progress"), tasks=[_TASK])
    assert isinstance(verdict, notify_turn.NotYet)


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [{"resend": True}, {"context": True}, {}])
async def test_a_firing_turn_stopped_before_its_input_ran_fires_again(held):
    state = _state(
        **{PENDING_INPUT_KEY: held}, automation_execution_id="exec-1", automation_id="auto-1"
    )
    assert isinstance(await _verdict(state), restart.FiringRunsAgain)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "job"),
    [
        (None, None),
        (_state(no_turn=True), None),
        (_state(latest="run-2"), None),
        (_state(cancel_requested=RESTART_RESUME_TTL + timedelta(minutes=1)), None),
        (_state(**_waited(COMPUTER_WAIT_TTL + timedelta(minutes=1))), None),
    ],
    ids=["thread_gone", "archived_or_deleted", "newer_turn", "too_late", "waited_a_day"],
)
async def test_nothing_is_owed(state, job):
    verdict = await _verdict(state, job=job)
    assert isinstance(verdict, NotOwed)
    assert verdict.wake is False


def _message(interrupted, tasks=()):
    return restart.OwedResume(
        user_id="u-1",
        workspace_id="ws-1",
        interrupted=interrupted,
        tasks=tuple(restart.StoppedTask(**task) for task in tasks),
    ).message(steered=False)


def test_the_resume_message_for_an_interrupted_turn():
    assert _message(True) == (
        "<system>\n"
        "Your previous turn was paused by a restart before it "
        "finished. Continue where you left off. Before repeating a tool call "
        "from that turn, check whether it already took effect.\n"
        "</system>"
    )


@pytest.mark.asyncio
async def test_a_turn_that_lost_its_computer_is_resumed_saying_so():
    verdict = await _verdict(_state(**{RESTART_REASON_META: COMPUTER_LOST}))
    assert isinstance(verdict, restart.OwedResume) and verdict.computer_lost
    assert verdict.message(steered=False) == (
        "<system>\n"
        "Your previous turn was paused because the connection to the computer "
        "running it was lost. Continue where you left off. Before repeating a "
        "tool call from that turn, check whether it already took effect.\n"
        "</system>"
    )
    assert not (await _verdict(_state())).computer_lost


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resumed, owed",
    [({RESUMED_LOST_META: True}, False), ({}, True)],
    ids=["its-resume-lost-it-again", "another-turn-lost-it"],
)
async def test_a_resume_that_loses_its_computer_again_is_not_resumed(resumed, owed):
    """A machine that keeps dropping must not resume without end: the
    resume of a lost computer's turn that loses it again stops there. Any
    other turn that loses it, the user's or a report-back's, is resumed."""
    state = _state(**{RESTART_REASON_META: COMPUTER_LOST}, **resumed)
    verdict = await _verdict(state)
    assert isinstance(verdict, restart.OwedResume) is owed
    if not owed:
        assert isinstance(verdict, NotOwed) and "lost it again" in verdict.reason


@pytest.mark.asyncio
async def test_a_resume_that_lost_its_computer_again_still_offers_back_the_subagents_it_stopped():
    """Its stop took them down for a resume to offer back; declining the turn
    must not leave that work killed with no word to the agent."""
    state = _state(**{RESTART_REASON_META: COMPUTER_LOST, RESUMED_LOST_META: True})
    verdict = await _verdict(state, [{**_TASK, "parent_run_id": "run-1"}])
    assert isinstance(verdict, restart.OwedResume)
    assert not verdict.interrupted and verdict.retry_run_id is None
    # Its turn goes on from no wait, so START must not ask for one.
    assert "resumes_run_id" not in restart.resume_turn(verdict, "key")[1]
    assert verdict.message(steered=False) == (
        "<system>\n"
        "A lost connection to the computer paused these background subagents before they finished:\n"
        "- Task-abc123 (research): Pull the 10-K\n"
        "Their prior work is preserved. Resume each one still needed with "
        'Task(action="resume", task_id=...).\n'
        "</system>"
    )


def test_a_lost_computers_resume_says_the_lost_connection_paused_its_subagents():
    message = restart.OwedResume(
        user_id="u-1", workspace_id="ws-1", interrupted=True,
        tasks=(restart.StoppedTask(**_TASK),), computer_lost=True,
    ).message(steered=False)
    assert "\nThe lost connection also paused these background subagents before they finished:\n" in message
    assert "deployment" not in message


def test_the_resume_message_lists_the_stopped_subagents():
    message = _message(True, [_TASK, {"task_id": "def456"}])
    assert message == (
        "<system>\n"
        "Your previous turn was paused by a restart before it "
        "finished. Continue where you left off. Before repeating a tool call "
        "from that turn, check whether it already took effect.\n"
        "The restart also paused these background subagents before they finished:\n"
        "- Task-abc123 (research): Pull the 10-K\n"
        "- Task-def456 (subagent)\n"
        "Their prior work is preserved. Resume each one still needed with "
        'Task(action="resume", task_id=...).\n'
        "</system>"
    )
    assert _message(False, [_TASK]).splitlines()[1] == (
        "A restart paused these background subagents before they finished:"
    )


@pytest.mark.asyncio
async def test_a_subagent_still_settling_its_stop_is_waited_for():
    fresh = _job(age=timedelta(seconds=5))
    verdict = await _verdict(_state(), job=fresh, unsettled=True)
    assert isinstance(verdict, notify_turn.NotYet)
    # Past the grace, one still running died with the process that stopped it.
    assert isinstance(await _verdict(_state(), unsettled=True), restart.OwedResume)


@pytest.mark.asyncio
@pytest.mark.parametrize("tasks", [(), (_TASK,)], ids=["alone", "with_subagents"])
async def test_a_retry_resume_posts_the_retry_route(tasks):
    owed = restart.OwedResume(
        user_id="u-1",
        workspace_id="ws-1",
        interrupted=True,
        tasks=tuple(restart.StoppedTask(**task) for task in tasks),
        retry_run_id="run-1",
    )
    pipeline = notify_turn.ReportPipeline(
        **{**restart.RESTART_PIPELINE.__dict__, "verdict": AsyncMock(return_value=owed)}
    )
    post = AsyncMock(return_value=("deleted", None))
    with (
        patch(_LATEST, AsyncMock(return_value=None)),
        patch.object(notify_turn, "park_while_thread_busy", AsyncMock(return_value=False)),
        patch.object(notify_turn, "post_notification_turn", post),
    ):
        await notify_turn.run_report_back(_job(), pipeline)
    kwargs = post.await_args.kwargs
    assert kwargs["route"] == "retry"
    body = dict(kwargs["body"])
    directives = body.pop("additional_context", [])
    # Whose call started them decides what a bot's retried turn may do.
    assert body.pop("about_tasks", []) == [task["task_id"] for task in tasks]
    assert body == {
        "run_id": "run-1",
        "workspace_id": "ws-1",
        "request_key": pipeline.request_key("job-1"),
    }
    # The input runs again as it was sent, so the stopped subagents ride
    # beside it.
    assert [d["type"] for d in directives] == ["directive"] * len(tasks)
    if tasks:
        assert directives[0]["content"].startswith("A restart paused")
        assert "Task-abc123 (research)" in directives[0]["content"]


@pytest.mark.asyncio
@pytest.mark.parametrize("waited", [660, 0])
@pytest.mark.parametrize(
    ("job", "owed"),
    [
        ({"run_id": "run-late"}, {}),
        # Another agent's message, and a command's end: their jobs hang off no run.
        ({"payload": {"sent_by_run_id": "run-late"}}, {}),
        ({}, {"told_by": ("run-late",)}),
    ],
    ids=["task", "agent_message", "command"],
)
async def test_a_report_is_as_old_as_what_its_own_turn_was_asked(job, owed, waited):
    """The turn that left the work going, not the thread's newest: the user
    may have written since."""
    owed = SimpleNamespace(
        user_id="u-1", workspace_id="ws-1", report_source=None, message=lambda steered: "done",
        **owed,
    )
    pipeline = notify_turn.ReportPipeline(
        **{
            **restart.RESTART_PIPELINE.__dict__,
            "verdict": AsyncMock(return_value=owed), "turn": notify_turn.message_turn,
        }
    )
    post = AsyncMock(return_value=("deleted", None))
    told_by = AsyncMock(return_value={"status": "completed", "metadata": {"waited_s": waited}})
    with (
        patch(_LATEST, AsyncMock(return_value={"status": "completed", "metadata": {}})),
        patch("src.server.database.runs.lifecycle.get_run", told_by),
        patch.object(notify_turn, "park_while_thread_busy", AsyncMock(return_value=False)),
        patch.object(notify_turn, "post_notification_turn", post),
    ):
        await notify_turn.run_report_back({**_job(), **job}, pipeline)
    told_by.assert_awaited_once_with("run-late")
    assert post.await_args.kwargs["body"].get("waited_s", 0) == waited


@pytest.mark.asyncio
async def test_a_report_kept_for_its_computer_is_older_by_that_wait():
    """Its order would be too, though what its turn was asked waited less."""
    asked = AsyncMock(return_value={"status": "completed", "metadata": {"waited_s": 60}})
    kept = {AWAITED_COMPUTER_SINCE: time.time() - 1200}
    with patch("src.server.database.runs.lifecycle.get_run", asked):
        assert (await notify_turn.as_old_as(kept, "run-1"))["waited_s"] == pytest.approx(1260, abs=5)
        assert await notify_turn.as_old_as({}, "run-1") == {"waited_s": 60}


@pytest.mark.asyncio
async def test_a_resume_kept_for_its_computer_counts_the_same_absence_once():
    lost = datetime.now(timezone.utc) - timedelta(minutes=6)
    dropped = AsyncMock(return_value={
        "status": "cancelled",
        "metadata": {
            "cancelled_by_user": False,
            "interrupted_by": "computer_lost",
            "computer_wait": {"since": lost.isoformat()},
        },
    })
    with patch("src.server.database.runs.lifecycle.get_run", dropped):
        kept = {AWAITED_COMPUTER_SINCE: time.time() - 300}
        assert (await notify_turn.as_old_as(kept, "run-1"))["waited_s"] == pytest.approx(360, abs=5)


@pytest.mark.asyncio
@pytest.mark.parametrize("own_check", [False, True], ids=["verdict", "own_check"])
async def test_only_a_pipelines_own_check_is_asked_again_after_an_unanswered_post(own_check):
    """A pipeline's own ``still_due`` asks whether the report may be delivered
    at all (a call the bot answered, or a chat it left), which a POST with no
    answer does not settle; the verdict a ``recheck`` pipeline asks is not
    asked again then, since only the retry's dedup can tell."""
    owed = restart.OwedResume(user_id="u-1", workspace_id="ws-1", interrupted=True)
    fields = {**restart.RESTART_PIPELINE.__dict__, "verdict": AsyncMock(return_value=owed)}
    if own_check:
        fields["still_due"] = AsyncMock(return_value=True)
    else:
        fields["recheck"] = True
    post = AsyncMock(return_value=("deleted", None))
    with (
        patch(_LATEST, AsyncMock(return_value=None)),
        patch.object(notify_turn, "park_while_thread_busy", AsyncMock(return_value=False)),
        patch.object(notify_turn, "post_notification_turn", post),
    ):
        await notify_turn.run_report_back(_job(), notify_turn.ReportPipeline(**fields))
    kwargs = post.await_args.kwargs
    assert kwargs["still_due"] is not None
    assert kwargs["recheck_unanswered"] is own_check


@pytest.mark.asyncio
async def test_a_resume_acks_once_its_turn_is_admitted():
    """Held through the resumed turn, the resumes of a restart that stopped
    many threads would queue past their TTL."""
    owed = restart.OwedResume(user_id="u-1", workspace_id="ws-1", interrupted=True)
    pipeline = notify_turn.ReportPipeline(
        **{**restart.RESTART_PIPELINE.__dict__, "verdict": AsyncMock(return_value=owed)}
    )
    terminal = AsyncMock()
    with (
        patch(_LATEST, AsyncMock(return_value=None)),
        patch.object(notify_turn, "post_notification_turn", AsyncMock(return_value=("ok", "rb-1"))),
        patch("src.server.database.runs.outbox.merge_job_payload", AsyncMock()),
        patch.object(notify_turn, "await_run_terminal", terminal),
    ):
        assert await notify_turn.run_report_back(_job(), pipeline) is None
    terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_resume_names_the_subagents_it_offers_back():
    """Whose call started them decides what a bot's resumed turn may do."""
    key = "00000000-0000-4000-8000-000000000001"
    _route, body = restart.resume_turn(await _verdict(_state(), [{**_TASK, "parent_run_id": "run-0"}]), key)
    assert body["about_tasks"] == [_TASK["task_id"]]
    _route, body = restart.resume_turn(await _verdict(_state()), key)
    assert "about_tasks" not in body


@pytest.mark.asyncio
async def test_the_resume_keeps_the_subagents_the_stopped_turn_was_sent_with():
    key = "00000000-0000-4000-8000-000000000001"
    _route, body = restart.resume_turn(await _verdict(_state(subagents_enabled=["research"])), key)
    assert body["subagents_enabled"] == ["research"]
    # An empty choice is one too; none made stays unsaid.
    _route, body = restart.resume_turn(await _verdict(_state(subagents_enabled=[])), key)
    assert body["subagents_enabled"] == []
    _route, body = restart.resume_turn(await _verdict(_state()), key)
    assert "subagents_enabled" not in body


@pytest.mark.asyncio
async def test_a_thread_no_longer_its_bots_is_not_resumed():
    bots = {"bot_id": "b-1", "bot_role": "conversation"}
    ran_as_it = _state(bot_id="b-1")
    assert isinstance(await _verdict(ran_as_it), NotOwed)
    assert isinstance(await _verdict({**_state(), **bots}), NotOwed)
    assert isinstance(await _verdict({**ran_as_it, **bots}), restart.OwedResume)


@pytest.mark.asyncio
async def test_a_draining_process_hands_the_job_back():
    """Uncounted: a drain outlasting the retries must not run the resume dead
    before there is a next process."""
    run, wait = AsyncMock(), AsyncMock()
    with (
        patch("src.server.services.runs.restart_drain.draining", return_value=True),
        patch.object(restart, "run_report_back", run),
        patch("src.server.database.runs.outbox_alerts.wait_for_room", wait),
    ):
        await restart.execute_restart_resume(_job())
    run.assert_not_awaited()
    assert wait.await_args.kwargs["attempts"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [True, False], ids=["declined", "newer_run"])
@pytest.mark.parametrize("refire", [False, True], ids=["resume", "firing"])
async def test_a_declined_resume_settles_the_stopped_run(settled, refire):
    settle = AsyncMock(return_value=settled)
    unresumed = AsyncMock()
    ended = AsyncMock()
    drainer = MagicMock()
    declined = (restart.FiringRunsAgain if refire else NotOwed)("why", wake=False)
    with (
        patch("src.server.services.runs.restart_drain.draining", return_value=False),
        patch.object(restart, "run_report_back", AsyncMock(return_value=declined)),
        patch("src.server.database.thread_post_calls.close_cut_calls", AsyncMock()),
        patch("src.server.database.runs.restart_resume.settle_declined", settle),
        patch("src.server.services.computer_wait_actions.publish_wait_ended", ended),
        patch("src.server.services.automation_settlement.settle_unresumed", unresumed),
        patch(
            "src.server.ports.outbox.nudge",
            new=drainer.nudge,
        ),
    ):
        await restart.execute_restart_resume(_job())
    settle.assert_awaited_once_with("thread-1", "run-1", refire=refire)
    assert drainer.nudge.call_count == int(settled)
    # The chat stops saying it waits, though no turn follows.
    assert ended.await_count == int(settled)
    # The decline's own jobs settle the firing; a user's newer turn leaves
    # it to end interrupted here.
    assert unresumed.await_count == int(not settled)


@pytest.mark.asyncio
async def test_a_resume_that_ran_or_comes_back_settles_nothing():
    # The turn that took it over settles at its own end, and a parked or
    # deferred job runs again.
    settle = AsyncMock()
    unresumed = AsyncMock()
    with (
        patch("src.server.services.runs.restart_drain.draining", return_value=False),
        patch.object(restart, "run_report_back", AsyncMock(return_value=None)),
        patch("src.server.database.runs.restart_resume.settle_declined", settle),
        patch("src.server.services.automation_settlement.settle_unresumed", unresumed),
    ):
        await restart.execute_restart_resume(_job())
    settle.assert_not_awaited()
    unresumed.assert_not_awaited()


_HANDED_OFF = {
    "user_id": "u-1",
    "origin_home_thread_id": "home-1",
    "origin_dispatch_gen": "gen-1",
}


@pytest.mark.asyncio
async def test_settling_a_declined_stop_writes_what_its_finalize_held_back(
    mock_db_connection, mock_cursor
):
    from src.server.database.runs import restart_resume as rr_db

    mock_cursor.fetchone.return_value = {
        "conversation_response_id": "run-1",
        "conversation_thread_id": "thread-1",
        "status": "cancelled",
        "run_seq": 3,
        "interrupt_reason": None,
        "metadata": {RESTART_INTERRUPTED_META: True, **_HANDED_OFF},
    }
    release = AsyncMock(return_value=1)
    enqueue = AsyncMock()
    with (
        patch.object(rr_db, "release_deferred_notifications", release),
        patch.object(rr_db, "enqueue_hooks", enqueue),
    ):
        assert await rr_db.settle_declined("thread-1", "run-1") is True
    release.assert_awaited_once()
    # It becomes an ordinary stop, which no later turn carries on.
    unstamp = mock_cursor.execute.await_args_list[-1].args
    assert "metadata - %s::text" in unstamp[0]
    mark, added, run_id = unstamp[1]
    assert (mark, added.obj, run_id) == (RESTART_INTERRUPTED_META, {}, "run-1")
    jobs = enqueue.await_args.kwargs["jobs"]
    assert [j.hook_type for j in jobs] == ["report_back"]
    assert jobs[0].payload["final_status"] == "cancelled"


@pytest.mark.asyncio
async def test_a_firing_turn_declined_before_its_input_ran_is_handed_to_run_again(
    mock_db_connection, mock_cursor
):
    from src.server.database.runs import restart_resume as rr_db

    mock_cursor.fetchone.return_value = {
        "conversation_response_id": "run-1",
        "conversation_thread_id": "thread-1",
        "status": "cancelled",
        "run_seq": 3,
        "interrupt_reason": None,
        "metadata": {
            RESTART_INTERRUPTED_META: True,
            "user_id": "u-1",
            "automation_execution_id": "exec-1",
            "automation_id": "auto-1",
        },
    }
    mock_cursor.rowcount = 1
    enqueue = AsyncMock()
    with (
        patch.object(rr_db, "release_deferred_notifications", AsyncMock()),
        patch.object(rr_db, "enqueue_hooks", enqueue),
    ):
        assert await rr_db.settle_declined("thread-1", "run-1", refire=True) is True
    sql, params = mock_cursor.execute.await_args_list[-1].args
    assert "SET status = 'pending'" in sql and params == ("exec-1", "run-1")
    types = [j.hook_type for j in enqueue.await_args.kwargs["jobs"]]
    assert "automation_settle" not in types and "automation_handoff" in types


@pytest.mark.asyncio
async def test_a_thread_holds_its_reports_for_the_resume():
    stopped = _state()
    stopped["cancel_requested_at"] = datetime.now(timezone.utc)
    with patch.object(notify_turn, "_card_waits", AsyncMock(return_value=False)):
        assert await notify_turn.holds_notifications("thread-1", stopped) is True
        stopped["cancel_requested_at"] -= RESTART_RESUME_TTL + timedelta(minutes=1)
        assert await notify_turn.holds_notifications("thread-1", stopped) is False


@pytest.mark.asyncio
async def test_a_resume_asks_again_by_the_clock_instead_of_parking():
    """The thread is held for the resume, so nothing ending on it releases a
    parked one: a run not ended yet, or a refused POST, asks again later."""
    owed = restart.OwedResume(user_id="u-1", workspace_id="ws-1", interrupted=True)
    waits = AsyncMock(return_value=True)
    for verdict, post_outcome in (
        (notify_turn.NotYet("not yet", wait_s=15), None),
        (owed, ("cap", None)),
    ):
        pipeline = notify_turn.ReportPipeline(
            **{**restart.RESTART_PIPELINE.__dict__, "verdict": AsyncMock(return_value=verdict)}
        )
        park = AsyncMock(return_value=True)
        with (
            patch(_LATEST, AsyncMock(return_value=None)),
            patch.object(notify_turn, "park_while_thread_busy", park),
            patch.object(notify_turn, "post_notification_turn", AsyncMock(return_value=post_outcome)),
            patch("src.server.database.runs.outbox_alerts.wait_for_room", waits),
        ):
            assert await notify_turn.run_report_back(_job(), pipeline) is None
        park.assert_not_awaited()
    assert waits.await_count == 2


@pytest.mark.asyncio
async def test_a_newer_run_settles_the_thread_itself(mock_db_connection, mock_cursor):
    from src.server.database.runs import restart_resume as rr_db

    mock_cursor.fetchone.return_value = {"conversation_response_id": "run-2"}
    release = AsyncMock()
    with patch.object(rr_db, "release_deferred_notifications", release):
        assert await rr_db.settle_declined("thread-1", "run-1") is False
    release.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stamp", "unwatched"),
    [(False, False), (True, True), (None, True)],
    ids=["watched", "unwatched", "admitted-before-the-stamp"],
)
async def test_a_resume_is_as_watched_as_the_turn_it_carries_on(stamp, unwatched):
    """A person's own turn cut short by a restart is still theirs: its resume
    must not be ended as a turn nobody sees when their machine stops
    answering. One nobody watched (a wake, a report-back) stays unwatched,
    and so does the resume of a run admitted before the stamp, as every
    resume was then: an automation's turn across the deploy stays one."""
    from src.server.contracts.turn_kinds import UNWATCHED_RUN_META
    from src.server.handlers.chat.request_prep import PriorThread, build_turn_context
    from src.server.models.chat import ChatRequest
    from src.server.services.report_back.handoff import carry

    meta = {} if stamp is None else {UNWATCHED_RUN_META: stamp}
    stopped = _state(**meta)
    verdict = await _verdict(stopped)
    route, body = restart.resume_turn(verdict, "00000000-0000-4000-8000-000000000001")

    assert route == "messages"
    assert body["query_type"] == "system"
    resume = ChatRequest(**body)
    stopped_run = {**stopped, "cancel_requested_at": datetime.now(timezone.utc)}
    carried = carry.carried_unwatched(resume, carry.PriorAttempt(stopped_run, None))
    context = build_turn_context(
        resume, PriorThread(), user_profile=None, carried_unwatched=carried
    )
    assert context.unwatched is unwatched
