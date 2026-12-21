"""SteeredReportInbox: which owed reports a live turn takes in, the hold that
makes the taking exclusive, and the confirm that closes them once the message
carrying them is checkpointed."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.report_back.handoff.executor import OwedAnalystReport

from harness.agent.middleware.steering import SteeredReport
from src.server.services.report_back import steer
from src.server.services.report_back.notify_turn import NotOwed

_REPORT_HOLDS = "src.server.database.runs.report_holds"
_STEERS = "src.server.database.runs.steers"
_BY_KEY = "src.server.database.runs.lifecycle.find_run_by_request_key"
_WAKE = "src.server.services.report_back.subagent.publish_cleared_wake"


@pytest.fixture(autouse=True)
def _no_admitted_turn():
    with patch(_BY_KEY, new=AsyncMock(return_value=None)) as by_key:
        yield by_key


@pytest.fixture(autouse=True)
def _no_message_to_the_dispatcher():
    with patch(
        "src.server.services.report_back.handoff.executor._messages_to_dispatcher",
        new=AsyncMock(return_value=((), False, False)),
    ) as sent:
        yield sent


@pytest.fixture(autouse=True)
def _no_live_hand_off():
    with patch(
        "src.server.database.runs.steers.has_live_hand_off",
        new=AsyncMock(return_value=False),
    ) as live:
        yield live


def _job(n: int, hook_type: str = "task_report_back") -> dict:
    return {"hook_outbox_id": f"job-{n}", "hook_type": hook_type, "payload": {}}


def _report(n: int) -> SteeredReport:
    return SteeredReport(
        job_id=f"job-{n}",
        content=f"report {n}",
        shown={"report_source": {"kind": "task", "task_id": str(n)}},
    )


async def _take(jobs, decisions, held, *, closed=(), hold=None, close=None):
    """Run a take with per-job decisions (keyed by call order), the ids the
    hold reports as won, and the ids the unowed close reports as won."""
    hold = hold or AsyncMock(return_value=held)
    close = close or AsyncMock(return_value=list(closed))
    wake = AsyncMock()
    with (
        patch(f"{_REPORT_HOLDS}.list_steerable_report_jobs", new=AsyncMock(return_value=jobs)),
        patch(f"{_REPORT_HOLDS}.hold_steered_report_jobs", new=hold),
        patch(f"{_REPORT_HOLDS}.close_unowed_report_jobs", new=close),
        patch.object(steer, "_task_offer", new=AsyncMock(side_effect=decisions)),
        patch.object(steer, "_analyst_offer", new=AsyncMock(side_effect=decisions)),
        patch(_WAKE, new=wake),
    ):
        reports = await steer.SteeredReportInbox().take(
            "t-1", "run-A", kinds=("report",)
        )
    return reports, hold, close, wake


@pytest.mark.asyncio
async def test_holds_reports_it_hands_over_and_closes_unowed_jobs():
    jobs = [_job(1), _job(2), _job(3), _job(4)]
    decisions = [_report(1), NotOwed("delivered"), None, _report(4)]

    reports, hold, close, wake = await _take(
        jobs, decisions, held=["job-1"], closed=["job-2"]
    )

    # job-3 (left to its executor) is neither held nor closed; job-4 was lost
    # to its executor between the read and the hold.
    hold.assert_awaited_once_with(["job-1", "job-4"], run_id="run-A", watch=None)
    close.assert_awaited_once_with(["job-2"])
    assert reports == [_report(1)]
    wake.assert_awaited_once_with("t-1")


@pytest.mark.asyncio
async def test_held_reports_keep_oldest_first_order():
    reports, *_ = await _take(
        [_job(1), _job(2)], [_report(1), _report(2)], held=["job-2", "job-1"]
    )

    assert [r.job_id for r in reports] == ["job-1", "job-2"]


@pytest.mark.asyncio
async def test_jobs_are_decided_concurrently():
    """Each decision reads the ledger and Redis; a turn waits on all of them
    before its model call, so they must not queue behind each other."""
    second_started = asyncio.Event()

    async def first(job):
        await asyncio.wait_for(second_started.wait(), timeout=1)
        return _report(1)

    async def second(job):
        second_started.set()
        return _report(2)

    offers = iter([first, second])

    async def _offer(job):
        return await next(offers)(job)

    with (
        patch(
            f"{_REPORT_HOLDS}.list_steerable_report_jobs",
            new=AsyncMock(return_value=[_job(1), _job(2)]),
        ),
        patch(
            f"{_REPORT_HOLDS}.hold_steered_report_jobs",
            new=AsyncMock(return_value=["job-1", "job-2"]),
        ),
        patch(f"{_REPORT_HOLDS}.close_unowed_report_jobs", new=AsyncMock(return_value=[])),
        patch.object(steer, "_task_offer", new=_offer),
        patch(_WAKE, new=AsyncMock()),
    ):
        reports = await steer.SteeredReportInbox().take("t-1", "run-A", kinds=("report",))

    assert [r.job_id for r in reports] == ["job-1", "job-2"]


@pytest.mark.asyncio
async def test_a_job_whose_read_fails_is_left_to_its_executor():
    reports, hold, close, _ = await _take(
        [_job(1), _job(2)], [RuntimeError("boom"), _report(2)], held=["job-2"]
    )

    hold.assert_awaited_once_with(["job-2"], run_id="run-A", watch=None)
    close.assert_awaited_once_with([])
    assert reports == [_report(2)]


@pytest.mark.asyncio
async def test_listing_failure_takes_nothing():
    with patch(
        f"{_REPORT_HOLDS}.list_steerable_report_jobs",
        new=AsyncMock(side_effect=RuntimeError("db down")),
    ):
        assert await steer.SteeredReportInbox().take("t-1", "run-A", kinds=("report",)) == []


@pytest.mark.asyncio
async def test_hold_failure_takes_nothing_but_still_closes_unowed_jobs():
    hold = AsyncMock(side_effect=RuntimeError("db down"))

    reports, _, close, _ = await _take(
        [_job(1), _job(2)], [_report(1), NotOwed("delivered")], held=[], hold=hold,
        closed=["job-2"],
    )

    assert reports == []
    close.assert_awaited_once_with(["job-2"])


@pytest.mark.asyncio
async def test_close_failure_keeps_the_reports_already_held():
    """The hold has committed; dropping its reports here would park them
    until the turn ends, unseen by the turn that holds them."""
    close = AsyncMock(side_effect=RuntimeError("db down"))

    reports, *_ = await _take(
        [_job(1), _job(2)], [_report(1), NotOwed("delivered")], held=["job-1"],
        close=close,
    )

    assert reports == [_report(1)]


_OVERTAKING = "src.server.services.report_back.handoff.executor.overtaking_run"


def _analyst_payload(thread_id: str, **extra) -> dict:
    """The analyst's thread as this build's enqueue writes it, under both names."""
    return {"analyst_thread_id": thread_id, "ptc_thread_id": thread_id, **extra}


def _held_analyst(n: int, run_id: str) -> dict:
    return {
        "hook_outbox_id": f"job-{n}",
        "hook_type": "report_back",
        "run_id": run_id,
        "payload": _analyst_payload(f"ptc-{n}"),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("release_fails", [False, True])
async def test_a_report_a_newer_run_took_over_after_the_read_is_given_back(
    release_fails,
):
    # job-1's analyst thread started a newer run between the offer's read and
    # the hold; job-2's did not.
    jobs = [_held_analyst(1, "run-old"), _held_analyst(2, "run-2")]
    newer = {"ptc-1": "run-newer", "ptc-2": None}
    overtaking = AsyncMock(side_effect=lambda _run, analyst: newer[analyst])
    release = AsyncMock(
        side_effect=RuntimeError("db") if release_fails else None,
        return_value=["job-1"],
    )
    with (
        patch(_OVERTAKING, new=overtaking),
        patch(f"{_REPORT_HOLDS}.release_steered_report_jobs", new=release),
    ):
        reports, *_ = await _take(
            jobs, [_report(1), _report(2)], held=["job-1", "job-2"]
        )

    release.assert_awaited_once_with(["job-1"], run_id="run-A")
    # A failed release still keeps it out: the run's finalize releases it.
    assert reports == [_report(2)]


@pytest.mark.asyncio
async def test_a_held_report_whose_thread_cannot_be_read_again_is_given_back():
    release = AsyncMock(return_value=["job-1"])
    with (
        patch(_OVERTAKING, new=AsyncMock(side_effect=RuntimeError("db"))),
        patch(f"{_REPORT_HOLDS}.release_steered_report_jobs", new=release),
    ):
        reports, *_ = await _take(
            [_held_analyst(1, "run-old")], [_report(1)], held=["job-1"]
        )

    release.assert_awaited_once_with(["job-1"], run_id="run-A")
    assert reports == []


_CLOSE_RESUMED_STOPS = "src.server.database.agent_messages.close_resumed_held_stops"


@pytest.mark.asyncio
@pytest.mark.parametrize("read_fails", [False, True])
async def test_a_stop_notice_whose_automation_resumed_after_the_read_is_not_shown(
    read_fails,
):
    """The verdict read the automation as stopped before the hold; one resumed
    in between is closed, not steered into the turn. A failed re-read shows
    it, as it read."""
    jobs = [_job(1, "automation_stopped"), _job(2, "automation_stopped")]
    recheck = AsyncMock(
        side_effect=RuntimeError("db") if read_fails else None,
        return_value=["job-1"],
    )
    with (
        patch.object(steer, "_pipeline_offer", new=AsyncMock(side_effect=[_report(1), _report(2)])),
        patch(_CLOSE_RESUMED_STOPS, new=recheck),
    ):
        reports, *_ = await _take(jobs, [], held=["job-1", "job-2"])

    recheck.assert_awaited_once_with(["job-1", "job-2"], "run-A")
    assert reports == ([_report(1), _report(2)] if read_fails else [_report(2)])


@pytest.mark.asyncio
async def test_a_take_that_closes_only_stop_notices_still_clears_the_wake():
    """The notices it closed were the thread's pending wake; leaving the wake
    up would open a turn with nothing to read."""
    jobs = [_job(1, "automation_stopped")]
    with (
        patch.object(steer, "_pipeline_offer", new=AsyncMock(return_value=_report(1))),
        patch(_CLOSE_RESUMED_STOPS, new=AsyncMock(return_value=["job-1"])),
    ):
        reports, _, _, wake = await _take(jobs, [], held=["job-1"])

    assert reports == []
    wake.assert_awaited_once_with("t-1")


@pytest.mark.asyncio
async def test_a_take_holding_no_stop_notice_reads_no_automation():
    recheck = AsyncMock(return_value=[])
    with patch(_CLOSE_RESUMED_STOPS, new=recheck):
        await _take([_job(1)], [_report(1)], held=["job-1"])

    recheck.assert_not_awaited()


@pytest.mark.asyncio
async def test_confirm_closes_the_runs_held_reports_and_never_raises():
    # No alert among them: nothing to stamp ahead of the close.
    no_alerts = patch(f"{_REPORT_HOLDS}.held_notice_jobs", new=AsyncMock(return_value=[]))
    confirm = AsyncMock(return_value=["job-1"])
    with no_alerts, patch(f"{_STEERS}.confirm_jobs", new=confirm):
        await steer.SteeredReportInbox().confirm("run-A", ["job-1"])
    confirm.assert_awaited_once_with(["job-1"], owner=("run", "run-A"))

    with no_alerts, patch(
        f"{_STEERS}.confirm_jobs",
        new=AsyncMock(side_effect=RuntimeError("db down")),
    ):
        await steer.SteeredReportInbox().confirm("run-A", ["job-1"])


# ---------------------------------------------------------------------------
# _task_offer: the executor's verdict, behind the steer's own pre-checks
# ---------------------------------------------------------------------------

_SR = "src.server.database.runs.subagent_runs.get_task_run"
_TL = "src.server.database.runs.lifecycle.get_run"
_STOPPED_AT = datetime(2026, 8, 1, 12, 0, tzinfo=timezone.utc)


def _task_job(**payload) -> dict:
    base = {
        "task_run_id": "tr-1",
        "task_id": "abc123",
        "display_id": "Task-abc123",
        "subagent_type": "research",
        "description": "look things up",
    }
    base.update(payload)
    return {"hook_outbox_id": "job-1", "hook_type": "task_report_back", "payload": base}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "run_row",
    [None, {"result_delivered_at": "2026-01-01T00:00:00Z"}],
    ids=["run-row-gone", "result-delivered"],
)
async def test_task_offer_closes_a_report_owed_nothing(run_row):
    with patch(_SR, new=AsyncMock(return_value=run_row)):
        assert isinstance(await steer._task_offer(_task_job()), NotOwed)


@pytest.mark.asyncio
async def test_task_offer_closes_a_report_its_stopped_turn_covered():
    run_row = {
        "result_delivered_at": None,
        "parent_run_id": "run-P",
        "finalized_at": _STOPPED_AT - timedelta(seconds=30),
    }
    parent = {
        "status": "cancelled",
        "cancel_requested_at": _STOPPED_AT,
        "metadata": {"cancelled_by_user": True},
    }
    with (
        patch(_SR, new=AsyncMock(return_value=run_row)),
        patch(_TL, new=AsyncMock(return_value=parent)) as get_run,
    ):
        assert isinstance(await steer._task_offer(_task_job()), NotOwed)
    get_run.assert_awaited_once_with("run-P")


@pytest.mark.asyncio
async def test_task_offer_leaves_an_unlabelled_job_to_the_executor():
    assert await steer._task_offer(_task_job(task_run_id=None)) is None
    assert await steer._task_offer(_task_job(task_id=None)) is None


@pytest.mark.asyncio
async def test_task_offer_leaves_a_report_whose_turn_was_admitted(_no_admitted_turn):
    _no_admitted_turn.return_value = {"conversation_response_id": "run-R"}
    task_run = AsyncMock()
    with patch(_SR, new=task_run):
        assert await steer._task_offer(_task_job()) is None
    task_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_task_offer_steers_an_owed_report():
    run_row = {"result_delivered_at": None, "parent_run_id": None}
    with patch(_SR, new=AsyncMock(return_value=run_row)):
        offer = await steer._task_offer(_task_job())

    assert offer.job_id == "job-1"
    assert offer.content == (
        "<system>\n"
        "Background subagent Task-abc123 (research) completed while you were "
        "working.\n"
        "Task description: look things up\n"
        "</system>"
    )
    assert offer.shown["report_source"]["kind"] == "task"


# ---------------------------------------------------------------------------
# _analyst_offer
# ---------------------------------------------------------------------------

_CACHE = "src.utils.cache.redis_cache.get_cache_client"
_DELIVERIES = "src.server.services.report_back.handoff.requested_from.deliveries"


def _analyst_cache(origin: dict, *, member: bool = True) -> MagicMock:
    cache = MagicMock()
    cache.get_strict = AsyncMock(
        side_effect=lambda key: None if key.startswith("handoff_rb_run:") else origin
    )
    cache.client.sismember = AsyncMock(return_value=member)
    return cache


def _analyst_job(**over) -> dict:
    return {
        "hook_outbox_id": "job-1",
        "hook_type": "report_back",
        "payload": _analyst_payload("ptc-1", final_status="completed"),
        **over,
    }


def _origin(**over) -> dict:
    base = {
        "origin": "home",
        "report_back": True,
        "home_thread_id": "t-1",
        "user_id": "u-1",
    }
    base.update(over)
    return base


@pytest.mark.asyncio
async def test_analyst_offer_steers_an_owed_report():
    with patch(_CACHE, return_value=_analyst_cache(_origin())):
        offer = await steer._analyst_offer(_analyst_job(), "t-1")

    assert offer.job_id == "job-1"
    assert offer.content == (
        "<system>\n"
        "The work you sent to thread ptc-1 in a workspace has completed.\n"
        "</system>"
    )
    assert offer.shown["report_source"] == {
        "kind": "analyst",
        "thread_id": "ptc-1",
        "outcome": "completed",
    }


@pytest.mark.asyncio
async def test_analyst_offer_labels_the_run_it_reports():
    """A steered report labels its row as its own turn would: how the
    reported run ended, the runs it continued, and the hand-offs they took
    in as steers."""
    job = _analyst_job(
        run_id="run-1",
        payload=_analyst_payload("ptc-1", final_status="error"),
    )
    with (
        patch(_CACHE, return_value=_analyst_cache(_origin())),
        patch(
            "src.server.database.runs.lifecycle.get_latest_attempt",
            new=AsyncMock(return_value={"conversation_response_id": "run-1"}),
        ),
        patch(
            "src.server.database.runs.lifecycle.get_continued_runs",
            new=AsyncMock(return_value=["run-0", "run-1"]),
        ),
        patch(
            f"{_STEERS}.list_taken_hand_offs",
            # Taken in by one of the runs the report names, on its thread.
            new=AsyncMock(
                side_effect=lambda thread, runs: (
                    ["steer-1"] if (thread, runs) == ("ptc-1", ["run-0", "run-1"])
                    else []
                )
            ),
        ),
    ):
        offer = await steer._analyst_offer(job, "t-1")

    assert offer.shown["report_source"] == {
        "kind": "analyst",
        "thread_id": "ptc-1",
        "outcome": "error",
        "run_ids": ["run-0", "run-1"],
        "steer_ids": ["steer-1"],
    }


@pytest.mark.asyncio
async def test_analyst_offer_leaves_automation_reports_to_the_executor():
    with (
        patch(_CACHE, return_value=_analyst_cache(_origin())),
        patch(_DELIVERIES, return_value=[object()]),
    ):
        assert await steer._analyst_offer(_analyst_job(), "t-1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("origin", "member"),
    [(_origin(home_thread_id="t-other"), True), (_origin(), False), (None, True)],
    ids=["owed-to-another-thread", "pair-already-cleared", "origin-gone"],
)
async def test_analyst_offer_leaves_what_is_not_owed_here(origin, member):
    with patch(_CACHE, return_value=_analyst_cache(origin, member=member)):
        assert await steer._analyst_offer(_analyst_job(), "t-1") is None


_REPORT_MESSAGE = "src.server.services.report_back.handoff.executor.report_message"


@pytest.mark.asyncio
@pytest.mark.parametrize("going", [True, False])
async def test_analyst_offer_waits_out_a_message_still_on_its_way(going):
    """A pending message to this thread may be the one that closes the report;
    the executor drains after it on the same key, so a steer must not take
    the report ahead of it."""
    source = MagicMock()
    source.model_dump.return_value = {"kind": "analyst"}
    report = AsyncMock(return_value=("body", source))
    with (
        patch(_CACHE, return_value=_analyst_cache(_origin())),
        patch(
            "src.server.services.report_back.handoff.executor.analyst_report_verdict",
            new=AsyncMock(
                return_value=OwedAnalystReport(
                    origin=_origin(),
                    dispatcher_thread_id="t-1",
                    analyst_thread_id="ptc-1",
                    final_status="completed",
                    message_going=going,
                )
            ),
        ),
        patch(_REPORT_MESSAGE, new=report),
    ):
        offer = await steer._analyst_offer(_analyst_job(), "t-1")

    if going:
        assert offer is None
        report.assert_not_awaited()
    else:
        assert offer.job_id == "job-1"
        report.assert_awaited_once()


@pytest.mark.asyncio
async def test_analyst_offer_leaves_an_outcome_it_has_no_words_for():
    job = _analyst_job(payload=_analyst_payload("ptc-1", final_status="weird"))
    with patch(_CACHE, return_value=_analyst_cache(_origin())):
        assert await steer._analyst_offer(job, "t-1") is None


@pytest.mark.asyncio
async def test_analyst_offer_leaves_a_report_whose_summary_run_started(_no_admitted_turn):
    _no_admitted_turn.return_value = {"conversation_response_id": "run-R"}
    with patch(_CACHE, return_value=_analyst_cache(_origin())):
        assert await steer._analyst_offer(_analyst_job(), "t-1") is None


@pytest.mark.asyncio
async def test_analyst_offer_leaves_a_report_its_executor_is_posting():
    from src.server.services.report_back.handoff.executor import analyst_request_key

    cache = _analyst_cache(_origin())
    cache.get_strict = AsyncMock(
        side_effect=lambda key: (
            {"request_key": analyst_request_key("job-1")}
            if key.startswith("handoff_rb_run:")
            else _origin()
        )
    )
    with patch(_CACHE, return_value=cache):
        assert await steer._analyst_offer(_analyst_job(), "t-1") is None


@pytest.mark.asyncio
async def test_analyst_offer_leaves_a_report_a_newer_run_took_over():
    latest = AsyncMock(return_value={"conversation_response_id": "run-newer"})
    with (
        patch(_CACHE, return_value=_analyst_cache(_origin())),
        patch("src.server.database.runs.lifecycle.get_latest_attempt", new=latest),
    ):
        assert await steer._analyst_offer(_analyst_job(run_id="run-old"), "t-1") is None
    latest.assert_awaited_once_with("ptc-1")


@pytest.mark.asyncio
async def test_analyst_offer_carries_where_the_work_was_asked_for_inline():
    """Its own turn sends the reminder as additional context; a steer has no
    such field, so the message carries it as the request path renders it."""
    from src.server.models.additional_context import DirectiveContext
    from src.server.utils.directive_context import build_directive_reminder

    with (
        patch(_CACHE, return_value=_analyst_cache(_origin())),
        patch(
            "src.server.services.report_back.handoff.requested_from.reminder",
            return_value="Asked in a Slack conversation.",
        ),
    ):
        offer = await steer._analyst_offer(_analyst_job(), "t-1")

    assert offer.content == (
        "<system>\n"
        "The work you sent to thread ptc-1 in a workspace has completed.\n"
        "</system>"
    ) + build_directive_reminder(
        [DirectiveContext(content="Asked in a Slack conversation.")]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("listed", "kept_all", "past_the_page_counts"),
    [(3, False, False), (steer._REPORTS_PER_READ, False, True), (steer._REPORTS_PER_READ, True, False)],
)
async def test_a_full_page_counts_the_reports_past_it_as_new(listed, kept_all, past_the_page_counts):
    """A wait ends for a report the next take would hand over: one past a
    full page was never listed, so it is still new to the run, unless the
    page kept every report it listed, when the next take lists it again."""
    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    jobs = [
        {**_job(n), "created_at": at + timedelta(seconds=n)} for n in range(listed)
    ]
    inbox = steer.SteeredReportInbox()
    arrived = AsyncMock(return_value=True)
    with (
        patch(f"{_REPORT_HOLDS}.list_steerable_report_jobs", new=AsyncMock(return_value=jobs)),
        patch(f"{_REPORT_HOLDS}.hold_steered_report_jobs", new=AsyncMock(return_value=[])),
        patch(f"{_REPORT_HOLDS}.close_unowed_report_jobs", new=AsyncMock(return_value=[])),
        patch.object(
            steer, "_task_offer",
            new=AsyncMock(return_value=None if kept_all else NotOwed("delivered")),
        ),
        patch(f"{_STEERS}.run_inbox_arrived", new=arrived),
    ):
        await inbox.take("t-1", "run-A", kinds=("report",))
        await inbox.arrived("t-1", "run-A", kinds=("report",))
    since = arrived.await_args.kwargs["reports_since"]
    since_id = arrived.await_args.kwargs["reports_since_id"]
    if past_the_page_counts:
        # The listing's own order, so one tied with the last at its time counts.
        assert (since, since_id) == (jobs[-1]["created_at"], jobs[-1]["hook_outbox_id"])
    else:
        assert since > jobs[-1]["created_at"] and since_id is None


@pytest.mark.asyncio
async def test_a_full_page_of_messages_left_for_their_own_turn_counts_nothing_past_it():
    """Watched messages to another thread than the one the run reports to
    wait for a turn of their own: a page of only those is kept for later as
    a page left to executors is, so no report past it ends a wait while the
    next take lists the same page again."""
    from src.server.services.report_back import agent_message as agent_message_rb

    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    jobs = [
        {**_job(n, "agent_message"), "created_at": at + timedelta(seconds=n)}
        for n in range(steer._REPORTS_PER_READ)
    ]

    @contextlib.asynccontextmanager
    async def all_later(run_id, thread_id, listed):
        yield agent_message_rb.HoldTakeIn(
            later=frozenset(str(j["hook_outbox_id"]) for j in listed)
        )

    inbox = steer.SteeredReportInbox()
    arrived = AsyncMock(return_value=True)
    hold = AsyncMock(return_value=[])
    with (
        patch(f"{_REPORT_HOLDS}.list_steerable_report_jobs", new=AsyncMock(return_value=jobs)),
        patch(f"{_REPORT_HOLDS}.hold_steered_report_jobs", new=hold),
        patch(f"{_REPORT_HOLDS}.close_unowed_report_jobs", new=AsyncMock(return_value=[])),
        patch.object(
            steer, "_pipeline_offer",
            new=AsyncMock(side_effect=lambda job, pipeline: _report(int(job["hook_outbox_id"][4:]))),
        ),
        patch.object(agent_message_rb, "watch_for_hold", new=all_later),
        patch(f"{_STEERS}.run_inbox_arrived", new=arrived),
    ):
        assert await inbox.take("t-1", "run-A", kinds=("report",)) == []
        await inbox.arrived("t-1", "run-A", kinds=("report",))
    assert hold.await_args.args[0] == []
    since = arrived.await_args.kwargs["reports_since"]
    assert since > jobs[-1]["created_at"]
    assert arrived.await_args.kwargs["reports_since_id"] is None


@pytest.mark.asyncio
async def test_a_task_steer_to_resume_counts_before_any_report_read():
    """The next model call resumes a task a steer waits on, so a wait ends
    for one even in a run that has read no reports."""
    arrived = AsyncMock(return_value=True)
    with patch(f"{_STEERS}.run_inbox_arrived", new=arrived):
        assert await steer.SteeredReportInbox().arrived("t-1", "run-A", kinds=("resume",))
    assert arrived.await_args.kwargs["resumes"] is True
    assert arrived.await_args.kwargs["reports_since"] is None


# -- a bot's own chat: each steer the user sends gets its id ---------------------


def _steer_job(n: int, **payload) -> dict:
    return {
        "hook_outbox_id": f"s-{n}",
        "hook_type": "steer",
        "payload": {"content": f"steer {n}", "request_key": f"rk-{n}", **payload},
        "before_run": True,
    }


def _numbering(start: int):
    """``number_messages`` handing out numbers from ``start``, one per message."""
    numbers = iter(range(start, start + 100))

    async def number(thread_id, messages, turn_index):
        return [next(numbers) for _ in messages]

    return AsyncMock(side_effect=number)


async def _take_steers(inbox, run_id: str, jobs: list[dict], numbered):
    with (
        patch(f"{_STEERS}.list_takeable_jobs", new=AsyncMock(return_value=jobs)),
        patch(
            f"{_STEERS}.hold_jobs",
            new=AsyncMock(return_value=[j["hook_outbox_id"] for j in jobs]),
        ),
        patch("src.server.database.bot_chat_messages.number_messages", new=numbered),
    ):
        return await inbox.take("t-1", run_id, kinds=("steer",))


@pytest.mark.asyncio
async def test_a_turn_in_a_bots_own_chat_numbers_each_steer_the_user_sent():
    """One batch, in reading order, keyed by each send; a steer an automation
    sent is nobody's message and has no id."""
    from src.server.contracts.message_refs import OwnChat
    from src.server.database.bot_chat_messages import Message

    inbox = steer.SteeredReportInbox()
    inbox.bind_turn("run-A", None, OwnChat("t-1", "ada-bots-1234", 2))
    numbered = _numbering(5)
    taken = await _take_steers(
        inbox,
        "run-A",
        [_steer_job(1), _steer_job(2, origin={"type": "automation"}), _steer_job(3)],
        numbered,
    )
    assert [(s.content, s.ref) for s in taken] == [
        ("steer 1", "ada-bots-1234#5"), ("steer 2", None), ("steer 3", "ada-bots-1234#6"),
    ]
    (thread_id, messages, turn_index), _ = numbered.await_args
    assert (thread_id, turn_index) == ("t-1", 2)
    assert messages == [
        Message("steer:s-1", "steer", "steer 1", "rk-1"),
        Message("steer:s-3", "steer", "steer 3", "rk-3"),
    ]


@pytest.mark.asyncio
async def test_a_steer_sent_with_no_key_is_keyed_by_its_job_and_held_by_no_key():
    """Keyed by its outbox row, which the turn it may open names alike; the
    app holds it by no key."""
    from src.server.contracts.message_refs import OwnChat
    from src.server.database.bot_chat_messages import steer_key

    inbox = steer.SteeredReportInbox()
    inbox.bind_turn("run-A", None, OwnChat("t-1", "ada-bots-1234", 2))
    numbered = _numbering(1)
    await _take_steers(inbox, "run-A", [_steer_job(1, request_key=None)], numbered)
    (message,) = numbered.await_args.args[1]
    assert (message.source_key, message.kind, message.request_key) == (
        steer_key("s-1"), "steer", None,
    )


@pytest.mark.asyncio
async def test_a_steer_with_file_comments_is_quoted_by_its_note():
    from src.server.contracts.message_refs import OwnChat

    inbox = steer.SteeredReportInbox()
    inbox.bind_turn("run-A", None, OwnChat("t-1", "ada-bots-1234", 2))
    numbered = _numbering(1)
    shown = {"note": "", "reading": "chat", "comments": [{"text": "this margin?"}]}
    job = _steer_job(
        1, content="<file-comments>...</file-comments>", artifact_comments=shown
    )
    await _take_steers(inbox, "run-A", [job], numbered)
    (message,) = numbered.await_args.args[1]
    assert message.text == "this margin?"


@pytest.mark.asyncio
@pytest.mark.parametrize("told", [None, "run-other"])
async def test_a_turn_not_told_of_an_own_chat_leaves_its_steers_unnumbered(told):
    """Only the run the turn runner told numbers, as any other run reads none."""
    from src.server.contracts.message_refs import OwnChat

    inbox = steer.SteeredReportInbox()
    if told:
        inbox.bind_turn(told, None, OwnChat("t-1", "ada-bots-1234", 2))
    numbered = _numbering(5)
    taken = await _take_steers(inbox, "run-A", [_steer_job(1)], numbered)
    assert [s.ref for s in taken] == [None]
    numbered.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_told_of_no_own_chat_leaves_its_steers_unnumbered():
    inbox = steer.SteeredReportInbox()
    inbox.bind_turn("run-A", None, None)
    numbered = _numbering(5)
    taken = await _take_steers(inbox, "run-A", [_steer_job(1)], numbered)
    assert [s.ref for s in taken] == [None]
    numbered.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_numbering_leaves_the_steers_without_ids():
    from src.server.contracts.message_refs import OwnChat

    inbox = steer.SteeredReportInbox()
    inbox.bind_turn("run-A", None, OwnChat("t-1", "ada-bots-1234", 2))
    taken = await _take_steers(
        inbox, "run-A", [_steer_job(1)], AsyncMock(side_effect=RuntimeError("db down"))
    )
    assert [(s.content, s.ref) for s in taken] == [("steer 1", None)]


@pytest.mark.asyncio
async def test_the_steers_a_turn_opens_with_are_numbered_in_its_own_chat():
    from src.server.contracts.message_refs import OwnChat

    with (
        patch(f"{_STEERS}.list_takeable_jobs", new=AsyncMock(return_value=[_steer_job(1)])),
        patch(f"{_STEERS}.hold_jobs", new=AsyncMock(return_value=["s-1"])),
        patch("src.server.database.bot_chat_messages.number_messages", new=_numbering(3)),
    ):
        own = await steer.take_steers_ahead("t-1", "run-A", OwnChat("t-1", "ada-bots-1234", 2))
        elsewhere = await steer.take_steers_ahead("t-1", "run-A")
    assert [s.ref for s in own] == ["ada-bots-1234#3"]
    assert [s.ref for s in elsewhere] == [None]


@pytest.mark.asyncio
async def test_the_steers_a_turn_opens_with_are_numbered_as_read_ahead_of_it():
    from src.server.contracts.message_refs import OwnChat

    numbered = _numbering(3)
    with (
        patch(f"{_STEERS}.list_takeable_jobs", new=AsyncMock(return_value=[_steer_job(1)])),
        patch(f"{_STEERS}.hold_jobs", new=AsyncMock(return_value=["s-1"])),
        patch("src.server.database.bot_chat_messages.number_messages", new=numbered),
    ):
        await steer.take_steers_ahead("t-1", "run-A", OwnChat("t-1", "ada-bots-1234", 2))
    assert [(m.source_key, m.kind) for m in numbered.await_args.args[1]] == [("steer:s-1", "ahead")]


@pytest.mark.asyncio
async def test_a_turns_opener_is_numbered_after_the_steers_waiting_ahead_of_it():
    """The turn reads the steers sent before its input first, so they are
    numbered first, in one batch with the opener; one sent after the input
    is not ahead of it."""
    from src.server.contracts.message_refs import OwnChat
    from src.server.database.bot_chat_messages import Message

    jobs = [_steer_job(1), {**_steer_job(2), "before_run": False}, _steer_job(3)]
    numbered = _numbering(7)
    opener = Message("send:rk-9", "opener", "how did TSMC guide?")
    with (
        patch(f"{_STEERS}.list_takeable_jobs", new=AsyncMock(return_value=jobs)) as listed,
        patch("src.server.database.bot_chat_messages.number_messages", new=numbered),
    ):
        ref = await steer.number_opening(OwnChat("t-1", "ada-1", 4), "run-A", opener)
    assert ref == "ada-1#9"
    assert listed.await_args.kwargs == {"run_id": "run-A", "limit": None}
    assert [(m.source_key, m.kind) for m in numbered.await_args.args[1]] == [
        ("steer:s-1", "ahead"), ("steer:s-3", "ahead"), ("send:rk-9", "opener"),
    ]


@pytest.mark.asyncio
async def test_an_opener_whose_steers_cannot_be_read_is_numbered_alone():
    from src.server.contracts.message_refs import OwnChat
    from src.server.database.bot_chat_messages import Message

    numbered = _numbering(2)
    opener = Message("send:rk-9", "opener", "hi")
    with (
        patch(f"{_STEERS}.list_takeable_jobs", new=AsyncMock(side_effect=RuntimeError("db"))),
        patch("src.server.database.bot_chat_messages.number_messages", new=numbered),
    ):
        ref = await steer.number_opening(OwnChat("t-1", "ada-1", 4), "run-A", opener)
    assert ref == "ada-1#2"
    assert numbered.await_args.args[1] == [opener]
