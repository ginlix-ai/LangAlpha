"""How a firing moves through its turn: admission, the line for a busy thread,
and each way it ends.

Locks the executor's side of the settlement contract: a turn that loses its
thread before admission gets back in line and runs as the automation now
stands; a wait ends skipped when the automation was paused or the server
stops, and survives a failed look; once its run reached the ledger, the
firing is that run's to settle (``automation_settlement``), however the drain
here ends.
"""

import asyncio
import time
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.runs.lifecycle import RunSlotBusyError
from src.server.handlers.chat.admission_gate import (
    ADMISSION_CONFLICT_CODES,
    admission_conflict_detail,
)
from src.server.services import automation_delivery
from src.server.services import automation_executor as executor_mod
from src.server.services.automation_delivery import Delivery, Target
from src.server.services import automation_computer_wait as computer_wait
from src.server.services.automation_computer_wait import (
    COMPUTER_WAIT_CAP_SECONDS,
    ONE_SHOT_WAIT_CAP_SECONDS,
)
from src.server.services.automation_executor import AutomationExecutor
from src.server.services.automation_outcomes import INTERRUPTED_ERROR, Outcome
from src.server.services.automation_settlement import settle_abandoned
from src.server.services.runs.admission import BUSY_STATES
from src.server.services.turn_runtime import TurnRoute
from src.server.services.writer_guard import WriterGuardUnavailable

_MOD = "src.server.services.automation_executor"
_WAIT = "src.server.services.automation_computer_wait"
_USER = "user-1"
_EXEC = "exec-1"
_HOME = get_home_workspace_id(_USER)


@pytest.mark.parametrize("state", sorted(BUSY_STATES))
def test_every_busy_admission_answer_sends_the_firing_back_to_wait(state):
    busy = HTTPException(status_code=409, detail=admission_conflict_detail(state))
    assert state in ADMISSION_CONFLICT_CODES
    assert executor_mod._lost_thread_race(busy)


def test_a_steer_probes_refusal_is_not_a_busy_thread():
    refused = HTTPException(
        status_code=409, detail=admission_conflict_detail("not_running")
    )
    assert not executor_mod._lost_thread_race(refused)


def _automation(**overrides):
    return {
        "automation_id": "auto-1",
        "user_id": _USER,
        "name": "",
        "instruction": "Summarize the market",
        "trigger_type": "cron",
        "workspace_id": _HOME,
        "thread_strategy": "new",
        "conversation_thread_id": None,
        "llm_model": None,
        "additional_context": None,
        "trigger_config": None,
        "status": "active",
        **overrides,
    }


def _run(run_id, status="completed", **metadata):
    return {"conversation_response_id": run_id, "status": status, "metadata": metadata}


@contextmanager
def _firing(turns, *, runs=None, busy=(), fresh=None, is_byok=(False,), away=()):
    """Patch everything a firing touches.

    ``turns`` stand in for successive astream calls. ``runs`` maps a turn's
    index to what the ledger says of its run (in progress by default).
    ``busy`` is what successive idle checks of the thread answer, and
    ``away`` what successive looks at the turn's computer do (reachable
    once they run out).
    """
    runs = runs or {}
    db = MagicMock()
    db.transition_execution = AsyncMock(return_value={"conversation_thread_id": None})
    db.settle_execution = AsyncMock(
        return_value={
            "conversation_thread_id": None,
            "conversation_response_id": None,
            "settled_from": "running",
        }
    )
    db.record_delivery = AsyncMock()
    db.stamp_delivery = AsyncMock(return_value=True)
    db.update_automation = AsyncMock()
    db.replace_automation_thread = AsyncMock(side_effect=lambda *a, **k: k["thread_id"])
    # The pinned tests all pin "thread-1", which no row backs: a pin still held.
    db.read_thread_pin = AsyncMock(return_value="thread-1")
    db.get_execution_status = AsyncMock(return_value="waiting")
    db.park_execution = AsyncMock(return_value=True)
    db.has_earlier_waiting_execution = AsyncMock(return_value=False)
    db.get_automation = AsyncMock(return_value=fresh)
    run_ids: list[str] = []

    def astream(**kwargs):
        run_ids.append(kwargs["run_id"])
        return turns[len(run_ids) - 1](**kwargs)

    async def get_run(run_id):
        index = run_ids.index(run_id)
        run = runs.get(index, "in_progress")
        if run is None or isinstance(run, dict):
            return run
        return _run(run_id, run)

    busy_answers = iter(busy)
    away_answers = iter(away)
    fx = SimpleNamespace(
        db=db,
        run_ids=run_ids,
        credit=AsyncMock(),
        byok=AsyncMock(side_effect=list(is_byok) * 4),
        started=AsyncMock(return_value=None),
        settled_webhook=AsyncMock(return_value=None),
        announce=AsyncMock(),
        astream=MagicMock(side_effect=astream),
    )
    with (
        patch(f"{_MOD}.auto_db", new=db),
        patch(f"{_MOD}.exec_db", new=db),
        patch(f"{_WAIT}.exec_db", new=db),
        patch("src.server.services.automation_settlement.auto_db", new=db),
        patch("src.server.services.automation_settlement.exec_db", new=db),
        patch("src.server.database.api_keys.is_byok_active", new=fx.byok),
        patch("src.server.database.oauth_tokens.has_any_oauth_token", new=AsyncMock(return_value=False)),
        patch(f"{_MOD}.enforce_credit_limit", new=fx.credit),
        patch(
            "src.server.database.workspace.get_workspace",
            new=AsyncMock(
                return_value={"workspace_id": _HOME, "user_id": _USER, "status": "running"}
            ),
        ),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=MagicMock(ensure_home_bound=AsyncMock()),
        ),
        patch(
            "src.server.services.ssh_computers.computer_away",
            new=AsyncMock(side_effect=lambda *_, **__: next(away_answers, None)),
        ),
        patch(f"{_MOD}.WebhookClient", return_value=MagicMock(fire_event=fx.started)),
        patch(
            "src.server.services.automation_settlement.WebhookClient",
            return_value=MagicMock(fire_event=fx.settled_webhook),
        ),
        patch(f"{_MOD}.publish_automation_wait", new=fx.announce),
        patch("src.server.services.automation_settlement.publish_automation_wait", new=AsyncMock()),
        patch(f"{_MOD}._thread_busy", new=AsyncMock(side_effect=lambda _: next(busy_answers, False))),
        patch(f"{_MOD}._WAIT_POLL_SECONDS", new=0),
        patch("src.server.database.runs.lifecycle.get_run", new=AsyncMock(side_effect=get_run)),
        patch("src.server.handlers.chat.astream_ptc_workflow", new=fx.astream),
    ):
        yield fx


async def _streams(**_):
    yield "event: message_chunk\ndata: {}\n\n"


def _loses(exc):
    async def turn(**_):
        raise exc
        yield  # an async generator, like the workflows

    return turn


def _settled(fx):
    return fx.db.settle_execution.await_args.kwargs


def _left_to_run(fx):
    """The run the firing was left to, which settles nothing here."""
    fx.db.settle_execution.assert_not_awaited()
    linked = [
        c.kwargs["conversation_response_id"]
        for c in fx.db.transition_execution.await_args_list
        if c.kwargs.get("conversation_response_id")
    ]
    assert len(set(linked)) == 1
    return linked[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lost",
    [
        RunSlotBusyError("thread-1"),
        HTTPException(status_code=409, detail=admission_conflict_detail("running")),
    ],
    ids=["run_slot", "busy_409"],
)
async def test_a_turn_that_loses_its_thread_runs_as_the_automation_now_stands(lost):
    fresh = _automation(instruction="Summarize the week")
    with _firing([_loses(lost), _streams], fresh=fresh, is_byok=(False, True)) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert fx.astream.call_count == 2
    second = fx.astream.call_args_list[1].kwargs
    assert second["user_input"] == "Summarize the week"
    # Credentials and the credit gate are read again after the wait.
    assert second["is_byok"] is True
    assert fx.credit.await_count == 2
    waited = [c.kwargs["to"] for c in fx.db.transition_execution.call_args_list]
    assert "waiting" in waited
    assert _left_to_run(fx) == fx.run_ids[1]


@pytest.mark.asyncio
async def test_a_home_turn_that_waited_for_its_thread_is_placed_again():
    """The wait can outlast where Home's turn was placed: Home back, or gone."""
    from ptc_agent.agent.middleware.runtime_context import HomeAway

    away = HomeAway("stand-in", "mac-1", "Mac", "cloud-1", "Cloud", at="t")
    lost = HTTPException(status_code=409, detail=admission_conflict_detail("running"))
    with (
        patch(
            "src.server.services.home_placement.place_home_turn",
            new=AsyncMock(side_effect=[away, None]),
        ),
        _firing([_loses(lost), _streams], fresh=_automation()) as fx,
    ):
        await AutomationExecutor().execute(_automation(), _EXEC)

    first, second = (c.kwargs["route"] for c in fx.astream.call_args_list)
    assert first.away == away and second.away is None


@pytest.mark.asyncio
async def test_a_wait_ends_skipped_when_the_automation_was_paused():
    lost = HTTPException(status_code=409, detail=admission_conflict_detail("running"))
    with _firing([_loses(lost)], fresh=_automation(status="paused")) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert fx.astream.call_count == 1
    assert _settled(fx)["to"] == "skipped"
    assert _settled(fx)["skip_reason"] == "user"
    assert _settled(fx)["from_statuses"] == ("waiting",)


@pytest.mark.asyncio
async def test_a_manual_run_of_a_paused_automation_runs_after_its_wait():
    paused = _automation(status="paused")
    lost = HTTPException(status_code=409, detail=admission_conflict_detail("running"))
    with _firing([_loses(lost), _streams], fresh=paused) as fx:
        await AutomationExecutor().execute(paused, _EXEC)

    assert fx.astream.call_count == 2
    assert _left_to_run(fx) == fx.run_ids[1]


@pytest.mark.asyncio
async def test_a_failed_look_keeps_the_firing_waiting():
    pinned = _automation(thread_strategy="continue", conversation_thread_id="thread-1")
    with _firing([_streams], busy=(True,), fresh=pinned) as fx:
        fx.db.get_execution_status.side_effect = [RuntimeError("db blip"), "waiting"]
        await AutomationExecutor().execute(pinned, _EXEC)

    assert fx.astream.call_count == 1
    assert _left_to_run(fx) == fx.run_ids[0]


@pytest.mark.asyncio
async def test_a_wait_for_the_thread_says_what_it_waits_for():
    pinned = _automation(thread_strategy="continue", conversation_thread_id="thread-1")
    with _firing([_streams], busy=(True,), fresh=pinned) as fx:
        await AutomationExecutor().execute(pinned, _EXEC)

    assert _wait_reasons(fx) == ["thread_busy"]


def _wait_reasons(fx):
    """What the firing waited for, in order: a park is a wait for the computer."""
    reasons = []
    for name, _, kwargs in fx.db.mock_calls:
        if name == "park_execution":
            reasons.append("computer_unreachable")
        elif name == "transition_execution" and kwargs["to"] == "waiting":
            reasons.append(kwargs.get("wait_reason"))
    return reasons


@pytest.mark.asyncio
async def test_shutdown_ends_a_wait_promptly():
    pinned = _automation(thread_strategy="continue", conversation_thread_id="thread-1")
    executor = AutomationExecutor()
    executor.stop_waiting()
    with _firing([_streams], busy=(True,) * 100, fresh=pinned) as fx:
        with patch(f"{_MOD}._WAIT_POLL_SECONDS", new=60):
            await asyncio.wait_for(executor.execute(pinned, _EXEC), timeout=5)

    fx.astream.assert_not_called()
    assert _settled(fx)["to"] == "skipped"
    assert _settled(fx)["skip_reason"] == "interrupted"


@pytest.mark.asyncio
async def test_a_turn_stopped_before_its_first_event_is_left_to_its_run():
    """Seen only cancelled at admission, and still the firing's own turn:
    its run settles it as the stop it was."""
    stopped = _run("run-1", "cancelled", cancelled_by_user=True)
    with _firing([_streams], runs={0: stopped}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _left_to_run(fx) == fx.run_ids[0]
    fx.started.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("run", ["completed", "error"])
async def test_a_run_already_over_at_admission_is_not_announced(run):
    """Its terminal notice may already be out from the settle job, and a
    start behind it would leave a channel showing a run that ended."""
    with _firing([_streams], runs={0: run}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _left_to_run(fx) == fx.run_ids[0]
    fx.started.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unavailable_writer_guard_is_ours():
    with _firing([_loses(WriterGuardUnavailable("budget"))], runs={0: None}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _settled(fx)["to"] == "failed"
    assert _settled(fx)["strike"] is None
    # Never admitted, so no run is named.
    assert _settled(fx)["conversation_response_id"] is None
    fx.started.assert_not_awaited()


def _breaks_after_admission(**_):
    async def turn():
        yield "event: message_chunk\ndata: {}\n\n"
        raise ConnectionError("stream read reset")

    return turn()


@pytest.mark.asyncio
@pytest.mark.parametrize("run", ["in_progress", "completed", "error"])
async def test_a_drain_that_breaks_after_admission_ends_as_the_run_does(run):
    """The run lives in the run executor: losing its stream is this task's
    failure, never a strike of its own."""
    with _firing([_breaks_after_admission], runs={0: run}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _left_to_run(fx) == fx.run_ids[0]


def _held_turn(*, admitted: bool):
    """A turn that never ends, after or before its run was admitted."""

    async def turn(**_):
        if admitted:
            yield "event: message_chunk\ndata: {}\n\n"
        await asyncio.Event().wait()
        yield "never"

    return turn


@pytest.mark.asyncio
async def test_a_stop_after_admission_leaves_the_firing_to_its_run():
    with _firing([_held_turn(admitted=True)]) as fx:
        task = asyncio.create_task(AutomationExecutor().execute(_automation(), _EXEC))
        while not fx.started.await_count:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert _left_to_run(fx) == fx.run_ids[0]


@pytest.mark.asyncio
async def test_a_stop_before_admission_interrupts_the_firing():
    with _firing([_held_turn(admitted=False)], runs={0: None}) as fx:
        task = asyncio.create_task(AutomationExecutor().execute(_automation(), _EXEC))
        while not fx.astream.call_count:
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert _settled(fx)["to"] == "failed"
    assert _settled(fx)["error_message"] == INTERRUPTED_ERROR
    assert _settled(fx)["conversation_response_id"] is None


# ─── Delivery through the messaging service ──────────────────────────

_HELD = Delivery(_EXEC, [Target(entry="slack:T/C", address="slack:T/C", name="#demo", ok=True)])
# A start the service didn't take, which leaves the run to the webhook.
_LEFT = Delivery(
    _EXEC,
    [Target(entry="slack:T/C", address=None, name=None, ok=False, message="Not linked")],
)
_DELIVERING = {"delivery_config": {"methods": ["slack:T/C"]}}


@contextmanager
def _delivery(*starts):
    """The messaging service's start, answering each of ``starts`` in turn
    (None: it asked nothing), and its finish.

    Entered after ``_firing``.
    """
    fx = SimpleNamespace(
        start=AsyncMock(side_effect=list(starts)),
        finish=AsyncMock(
            return_value=automation_delivery.Finish([{"method": "slack:T/C", "success": False}])
        ),
        manager=MagicMock(ensure_home_bound=AsyncMock()),
    )
    with (
        patch(f"{_MOD}.automation_delivery.start_run", new=fx.start),
        patch(
            "src.server.services.automation_settlement.automation_delivery.finish_run",
            new=fx.finish,
        ),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=fx.manager,
        ),
    ):
        yield fx


def _turn_args(fx):
    return fx.astream.call_args.kwargs


@pytest.mark.asyncio
async def test_a_held_run_tells_its_agent_where_to_send():
    automation = _automation(
        **_DELIVERING, additional_context=[{"type": "directive", "content": "Be brief."}]
    )
    with _firing([_streams]) as fx, _delivery(_HELD) as dx:
        await AutomationExecutor().execute(automation, _EXEC)

    args = _turn_args(fx)
    assert args["route"].role == "chief_of_staff"
    # The thread the run goes on, resolved before the start. Home is none of
    # the user's workspaces, so the run names none.
    assert args["thread_id"]
    dx.start.assert_awaited_once_with(automation, _EXEC, None, thread_id=args["thread_id"])
    contexts = [(c.type, c.content) for c in args["request"].additional_context]
    assert contexts == [
        ("directive", "Be brief."),
        ("directive", automation_delivery.reminder(_HELD.targets)),
    ]
    # Its sends name the firing, a hand-off records the targets for the turn
    # that reports it back, and its run row says how it delivers.
    assert args["extra_configurable"] == {
        "automation_execution_id": _EXEC,
        automation_delivery.DELIVERY_KEY: {
            "id": _EXEC,
            "targets": [t.as_dict() for t in _HELD.targets],
        },
    }
    assert args["run_metadata"] == {
        "automation_execution_id": _EXEC,
        "automation_id": "auto-1",
        **automation_delivery.run_metadata(_HELD),
    }
    # Its agent sends the result; nothing announces the start.
    fx.started.assert_not_awaited()
    assert _left_to_run(fx) == fx.run_ids[0]


@pytest.mark.asyncio
async def test_an_analysts_run_names_its_workspace_to_the_service():
    workspace = {"workspace_id": "ws-9", "user_id": _USER, "status": "running"}
    automation = _automation(**_DELIVERING, workspace_id="ws-9")
    with (
        _firing([_streams]) as fx,
        _delivery(_HELD) as dx,
        patch(
            "src.server.database.workspace.get_workspace",
            new=AsyncMock(return_value=workspace),
        ),
    ):
        await AutomationExecutor().execute(automation, _EXEC)

    args = _turn_args(fx)
    assert args["route"] == TurnRoute("ws-9", "analyst", _USER)
    dx.start.assert_awaited_once_with(automation, _EXEC, "ws-9", thread_id=args["thread_id"])
    assert args["extra_configurable"] == automation_delivery.turn_configurable(_HELD)


@pytest.mark.asyncio
async def test_a_run_the_messaging_service_did_not_take_runs_as_before():
    with _firing([_streams]) as fx, _delivery(None) as dx:
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    dx.start.assert_awaited_once()
    args = _turn_args(fx)
    assert args["request"].additional_context is None
    assert args["extra_configurable"] is None
    assert args["run_metadata"] == {"automation_execution_id": _EXEC, "automation_id": "auto-1"}
    fx.started.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_start_the_service_did_not_take_leaves_the_run_to_the_webhook():
    """Its agent is told nothing, and its run row carries why, for a settle
    whose webhook has nowhere to post."""
    with _firing([_streams]) as fx, _delivery(_LEFT):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    args = _turn_args(fx)
    assert args["request"].additional_context is None
    assert args["extra_configurable"] is None
    assert args["run_metadata"] == {
        "automation_execution_id": _EXEC,
        "automation_id": "auto-1",
        **automation_delivery.run_metadata(_LEFT),
    }
    fx.started.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_run_left_to_a_webhook_with_nowhere_to_post_records_why_it_failed():
    with (
        _firing([_loses(WriterGuardUnavailable("budget"))], runs={0: None}) as fx,
        _delivery(_LEFT) as dx,
    ):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    dx.finish.assert_not_awaited()
    fx.settled_webhook.assert_awaited_once()
    fx.db.record_delivery.assert_awaited_once_with(_EXEC, automation_delivery.unsent(_LEFT))


@pytest.mark.asyncio
async def test_a_held_run_that_fails_before_admission_ends_with_the_service():
    with (
        _firing([_loses(WriterGuardUnavailable("budget"))], runs={0: None}) as fx,
        _delivery(_HELD) as dx,
    ):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    assert _settled(fx)["to"] == "failed"
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[2] == "failed"
    assert dx.finish.await_args.kwargs["targets"] == _HELD.targets
    fx.settled_webhook.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_held_run_stopped_before_admission_ends_with_the_service():
    with (
        _firing([_held_turn(admitted=False)], runs={0: None}) as fx,
        _delivery(_HELD) as dx,
    ):
        task = asyncio.create_task(
            AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)
        )
        while not fx.astream.call_count:
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert _settled(fx)["error_message"] == INTERRUPTED_ERROR
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[2] == "failed"
    assert dx.finish.await_args.kwargs["targets"] == _HELD.targets
    fx.settled_webhook.assert_not_awaited()


_LIMIT = HTTPException(status_code=429, detail={"type": "credit_limit", "message": "Limit."})


@pytest.mark.asyncio
async def test_a_credit_refusal_before_the_turn_ends_with_the_service():
    """Refused before its delivery was handed over, the run still ends where
    it would have delivered: its targets get the failure notice, and no
    webhook event fires."""
    with _firing([_streams]) as fx, _delivery(_HELD) as dx:
        fx.credit.side_effect = _LIMIT
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    fx.astream.assert_not_called()
    assert _settled(fx)["failure_reason"] == "usage_limit"
    dx.start.assert_awaited_once()
    assert dx.start.await_args.kwargs["thread_id"] is None
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[1:3] == (_EXEC, "failed")
    assert dx.finish.await_args.kwargs["targets"] == _HELD.targets
    fx.settled_webhook.assert_not_awaited()
    # Refused, so the user's computer is left as it was.
    dx.manager.ensure_home_bound.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_analysts_refusal_names_its_workspace_to_the_service():
    workspace = {"workspace_id": "ws-9", "user_id": _USER, "status": "running"}
    automation = _automation(**_DELIVERING, workspace_id="ws-9")
    with (
        _firing([_streams]) as fx,
        _delivery(_HELD) as dx,
        patch(
            "src.server.database.workspace.get_workspace",
            new=AsyncMock(return_value=workspace),
        ),
    ):
        fx.credit.side_effect = _LIMIT
        await AutomationExecutor().execute(automation, _EXEC)

    dx.start.assert_awaited_once_with(automation, _EXEC, "ws-9", thread_id=None)
    dx.finish.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_refusal_with_nowhere_to_deliver_fires_the_webhook():
    with _firing([_streams]) as fx, _delivery(None) as dx:
        fx.credit.side_effect = _LIMIT
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    dx.start.assert_awaited_once()
    dx.finish.assert_not_awaited()
    fx.settled_webhook.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_firing_settled_before_its_turn_hands_nothing_over():
    with _firing([_streams]) as fx, _delivery(_HELD) as dx:
        fx.db.transition_execution.side_effect = [
            {"conversation_thread_id": None},  # pending -> running
            None,  # the thread could not be recorded: settled elsewhere
        ]
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    dx.start.assert_not_awaited()
    fx.astream.assert_not_called()


# ─── Delivery changed while the firing waited ─────────────────────────

_LOST = HTTPException(status_code=409, detail=admission_conflict_detail("running"))
_MOVED = {"delivery_config": {"methods": ["telegram:-100"]}}
# The start made again for the entries the automation has after the wait,
# filed under an id of its own.
_RESTARTED = Delivery(
    f"{_EXEC}.2",
    [Target(entry="telegram:-100", address="telegram:-100", name="Desk", ok=True)],
)


def _starts(dx):
    return [(c.args[0]["delivery_config"], c.args[1]) for c in dx.start.await_args_list]


@pytest.mark.asyncio
async def test_a_wait_that_outlasts_a_delivery_change_runs_with_the_new_one():
    """The run is reminded of, sends to and is stamped with the targets the
    automation has after the wait. The start made for the old entries is
    never finished, so nothing posts to a chat the user took off."""
    fresh = _automation(**_MOVED)
    with (
        _firing([_loses(_LOST), _streams], fresh=fresh) as fx,
        _delivery(_HELD, _RESTARTED) as dx,
    ):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    assert _starts(dx) == [
        (_DELIVERING["delivery_config"], _EXEC),
        (_MOVED["delivery_config"], f"{_EXEC}.2"),
    ]
    # On the same thread as the first.
    first, second = (c.kwargs["thread_id"] for c in dx.start.await_args_list)
    assert first == second == _turn_args(fx)["thread_id"]
    args = _turn_args(fx)
    assert [c.content for c in args["request"].additional_context] == [
        automation_delivery.reminder(_RESTARTED.targets)
    ]
    assert args["extra_configurable"] == automation_delivery.turn_configurable(
        _RESTARTED
    )
    assert args["extra_configurable"]["automation_execution_id"] == f"{_EXEC}.2"
    assert args["run_metadata"] == {
        "automation_execution_id": _EXEC,
        "automation_id": "auto-1",
        **automation_delivery.run_metadata(_RESTARTED),
    }
    dx.finish.assert_not_awaited()
    assert _left_to_run(fx) == fx.run_ids[1]


@pytest.mark.asyncio
async def test_a_refusal_after_a_delivery_change_ends_only_the_new_start():
    """A failed finish posts a notice to every target, so it goes to the
    targets the run had at its end, never the ones the user took off."""
    limit = HTTPException(status_code=429, detail={"type": "credit_limit", "message": "Limit."})
    with (
        _firing([_loses(_LOST)], fresh=_automation(**_MOVED)) as fx,
        _delivery(_HELD, _RESTARTED) as dx,
    ):
        fx.credit.side_effect = [None, limit]
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    assert _settled(fx)["failure_reason"] == "usage_limit"
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[1:3] == (f"{_EXEC}.2", "failed")
    assert dx.finish.await_args.kwargs["targets"] == _RESTARTED.targets


@pytest.mark.asyncio
async def test_a_delivery_taken_off_during_the_wait_ends_nothing_with_the_service():
    """The run now delivers nowhere through the service, and the start made
    before the wait is left to lapse."""
    with (
        _firing([_loses(_LOST), _loses(WriterGuardUnavailable("budget"))],
                runs={1: None}, fresh=_automation()) as fx,
        _delivery(_HELD, None) as dx,
    ):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    args = _turn_args(fx)
    assert args["request"].additional_context is None
    assert args["extra_configurable"] is None
    assert _settled(fx)["to"] == "failed"
    dx.finish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_wait_with_the_same_delivery_keeps_its_start():
    fresh = _automation(**_DELIVERING, instruction="Summarize the week")
    with (
        _firing([_loses(_LOST), _streams], fresh=fresh) as fx,
        _delivery(_HELD) as dx,
    ):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    dx.start.assert_awaited_once()
    args = _turn_args(fx)
    assert args["user_input"] == "Summarize the week"
    assert args["extra_configurable"] == automation_delivery.turn_configurable(_HELD)
    assert args["run_metadata"][automation_delivery.DELIVERY_KEY]["id"] == _EXEC


# ─── A process that dies after the start ──────────────────────────────


class _ProcessDied(BaseException):
    """The process going away mid-firing: nothing after it runs, no settle
    included, and the sweep is left to settle the firing by its rows."""


async def _dies(**_):
    raise _ProcessDied
    yield  # an async generator, like the workflows


def _kept(fx):
    """The execution row as the firing leaves it: the stamp its starts kept,
    which the settle reads in its transaction, and whose settle the first
    call that raises ``_ProcessDied`` stands for."""
    fx.kept = {}
    fx.dies_settling = False

    async def stamp(execution_id, stamp):
        fx.kept[execution_id] = stamp
        return True

    async def settle_execution(execution_id, **fields):
        if fx.dies_settling:
            fx.dies_settling = False
            raise _ProcessDied
        return {
            "conversation_thread_id": fields.get("conversation_thread_id"),
            "conversation_response_id": None,
            "settled_from": "running",
            "delivery": fx.kept.get(execution_id),
            "previous_failure_reason": None,
            "previous_delivery_result": None,
        }

    fx.db.stamp_delivery.side_effect = stamp
    fx.db.settle_execution.side_effect = settle_execution


async def _die_then_sweep(fx, dx, automation):
    """Run the firing until its process dies, then the sweep, which finds it
    running on the thread its start named, with no run linked."""
    with pytest.raises(_ProcessDied):
        await AutomationExecutor().execute(automation, _EXEC)
    row = {
        "automation_execution_id": _EXEC,
        "automation_id": "auto-1",
        "status": "running",
        "conversation_thread_id": dx.start.await_args.kwargs["thread_id"],
        "conversation_response_id": None,
        "user_id": _USER,
        "workspace_id": None,
    }
    return await settle_abandoned(automation, row, 300)


@pytest.mark.asyncio
async def test_a_held_run_whose_process_died_before_its_turn_ends_with_the_service():
    """The run row would have carried the delivery from START, which never
    came: the sweep ends the run the start handed over by what the execution
    kept, with a failed finish to its targets, and fires no webhook."""
    with _firing([_dies], runs={0: None}) as fx, _delivery(_HELD) as dx:
        _kept(fx)
        outcome = await _die_then_sweep(fx, dx, _automation(**_DELIVERING))

    assert outcome is Outcome.INTERRUPTED
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[1:3] == (_EXEC, "failed")
    assert dx.finish.await_args.kwargs["targets"] == _HELD.targets
    # The run's thread, so the notice links back to it.
    assert dx.finish.await_args.kwargs["thread_id"] == dx.start.await_args.kwargs["thread_id"]
    fx.settled_webhook.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_start_made_again_is_the_one_the_sweep_ends():
    """A wait that outlasted a delivery change started the run again under
    its own id: the execution keeps that start in place of the first, so the
    sweep ends it there and leaves the first to lapse."""
    with (
        _firing([_loses(_LOST), _dies], runs={1: None}, fresh=_automation(**_MOVED)) as fx,
        _delivery(_HELD, _RESTARTED) as dx,
    ):
        _kept(fx)
        outcome = await _die_then_sweep(fx, dx, _automation(**_DELIVERING))

    assert outcome is Outcome.INTERRUPTED
    assert [c.args for c in fx.db.stamp_delivery.await_args_list] == [
        (_EXEC, automation_delivery.stamp(_HELD)),
        (_EXEC, automation_delivery.stamp(_RESTARTED)),
    ]
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[1:3] == (f"{_EXEC}.2", "failed")
    assert dx.finish.await_args.kwargs["targets"] == _RESTARTED.targets
    fx.settled_webhook.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_delivery_taken_off_during_the_wait_leaves_the_sweep_nothing_to_end():
    """The start made before the wait is cleared off the execution, so the
    sweep fires the webhook and the start lapses, posting to no chat the
    user took off."""
    with (
        _firing([_loses(_LOST), _dies], runs={1: None}, fresh=_automation()) as fx,
        _delivery(_HELD, None) as dx,
    ):
        _kept(fx)
        await _die_then_sweep(fx, dx, _automation(**_DELIVERING))

    assert [c.args for c in fx.db.stamp_delivery.await_args_list] == [
        (_EXEC, automation_delivery.stamp(_HELD)),
        (_EXEC, None),
    ]
    dx.finish.assert_not_awaited()
    fx.settled_webhook.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_refused_firing_whose_process_died_before_its_settle_ends_with_the_service():
    """A firing refused before its turn makes its start then and settles at
    once; a process gone in between leaves the sweep the start it kept."""
    with _firing([_streams]) as fx, _delivery(_HELD) as dx:
        _kept(fx)
        fx.dies_settling = True
        fx.credit.side_effect = _LIMIT
        outcome = await _die_then_sweep(fx, dx, _automation(**_DELIVERING))

    assert outcome is Outcome.INTERRUPTED
    fx.astream.assert_not_called()
    dx.finish.assert_awaited_once()
    assert dx.finish.await_args.args[1:3] == (_EXEC, "failed")
    assert dx.finish.await_args.kwargs["thread_id"] is None
    fx.settled_webhook.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_firing_that_asks_nothing_writes_nothing_to_keep():
    with _firing([_streams]) as fx, _delivery(None):
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    fx.db.stamp_delivery.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_start_that_cannot_be_kept_still_runs_its_turn():
    """The run row carries the delivery from START all the same."""
    with _firing([_streams]) as fx, _delivery(_HELD):
        fx.db.stamp_delivery.side_effect = RuntimeError("db down")
        await AutomationExecutor().execute(_automation(**_DELIVERING), _EXEC)

    args = _turn_args(fx)
    assert args["run_metadata"][automation_delivery.DELIVERY_KEY]["id"] == _EXEC
    assert _left_to_run(fx) == fx.run_ids[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("llm_model", ["m-auto", None])
async def test_an_automation_turn_runs_its_own_model_not_the_threads(llm_model):
    """An automation on a thread runs the model it was set up with (null: the
    account default) and leaves the thread's own model as it found it. It calls
    the run generators directly, past the send route that reads and keeps one."""
    pinned = _automation(
        thread_strategy="continue", conversation_thread_id="thread-1", llm_model=llm_model
    )
    turn_model = AsyncMock(return_value="m-thread")
    with (
        _firing([_streams], fresh=pinned) as fx,
        patch("src.server.services.llm.thread_model.turn_model", new=turn_model),
    ):
        await AutomationExecutor().execute(pinned, _EXEC)

    kwargs = fx.astream.call_args.kwargs
    assert kwargs["request"].llm_model == llm_model
    assert kwargs.get("named_model") is None
    turn_model.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_chief_of_staff_automation_runs_in_home():
    """Home's row is a workspace row too, and an automation stored in it runs
    there as the Chief of Staff, not as an analyst of that row."""
    home = {"workspace_id": _HOME, "user_id": _USER, "status": "running", "computer_id": "c-1"}
    manager = MagicMock(ensure_home_bound=AsyncMock())
    with (
        _firing([_streams]) as fx,
        patch("src.server.database.workspace.get_workspace", new=AsyncMock(return_value=home)),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=manager,
        ),
    ):
        await AutomationExecutor().execute(_automation(workspace_id=_HOME), _EXEC)

    turn = fx.astream.call_args.kwargs
    assert turn["request"].workspace_id == _HOME
    assert turn["route"] == TurnRoute(_HOME, "chief_of_staff", _USER)
    manager.ensure_home_bound.assert_awaited_once_with(_USER)


@pytest.mark.asyncio
@pytest.mark.parametrize("checked", ["computer-1", None])
async def test_a_run_now_starts_its_turn_held_to_the_computer_it_was_checked_on(checked):
    """Read off the row the start moves, whichever process starts it."""
    with _firing([_streams]) as fx, _delivery(None):
        fx.db.transition_execution.return_value = {
            "conversation_thread_id": None, "checked_computer_id": checked,
        }
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _turn_args(fx)["request"].checked_computer_id == checked


_MAC = {"computer_id": "mac-1", "name": "MacBook"}
_PRICE = {"symbol": "NVDA", "conditions": [{"type": "price_above", "value": 200}]}


def _parked(automation_id="auto-1", **verdict):
    """A firing parked for its computer, as the scheduler's sweep lists it."""
    return {
        "automation_execution_id": _EXEC,
        "automation_id": automation_id,
        "user_id": _USER,
        "parked_status": "active",
        "superseded": False,
        "reachable": False,
        "stand_in": False,
        "expired": False,
        **verdict,
    }


async def _sweep_parked(fx, row):
    """The scheduler's sweep over one parked firing, settling for real."""
    from src.server.services import automation_computer_wait

    with patch(f"{_WAIT}.auto_db", new=fx.db):
        await automation_computer_wait.sweep_one(row, MagicMock(), stopping=lambda: False)


@pytest.mark.asyncio
async def test_a_firing_parks_for_its_computer_without_running():
    """A machine asleep is not the automation failing: the firing waits for
    it, parked in Postgres, rather than fail at its connect and count a
    strike."""
    with _firing([_streams], fresh=_automation(), away=(_MAC,)) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    moves = fx.db.transition_execution.call_args_list
    assert [c.kwargs["to"] for c in moves] == ["running"]
    assert _wait_reasons(fx) == ["computer_unreachable"]
    parked = fx.db.park_execution.await_args.kwargs
    assert parked["awaits_computer"] == "mac-1"
    assert parked["parked_status"] == "active"
    assert parked["wait_seconds"] == COMPUTER_WAIT_CAP_SECONDS
    # The credit gate is asked once the firing runs, whose verdict a night's
    # wait must not outlive.
    fx.credit.assert_not_awaited()
    fx.astream.assert_not_called()
    fx.db.settle_execution.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "trigger",
    [
        {"trigger_type": "once"},
        {"trigger_type": "price", "trigger_config": _PRICE},
    ],
    ids=["one-time", "one-shot price alert"],
)
async def test_an_automation_that_runs_once_waits_days_for_its_computer(trigger):
    """Nothing later stands in for it, so a late run beats none."""
    automation = _automation(**trigger)
    with _firing([_streams], fresh=automation, away=(_MAC,)) as fx:
        await AutomationExecutor().execute(automation, _EXEC)

    assert fx.db.park_execution.await_args.kwargs["wait_seconds"] == ONE_SHOT_WAIT_CAP_SECONDS


@pytest.mark.asyncio
async def test_a_price_alert_that_re_arms_waits_a_day_for_its_computer():
    """Its next crossing stands in for this one, as the settle's own rule
    says (``runs_once``)."""
    automation = _automation(
        trigger_type="price",
        trigger_config={**_PRICE, "retrigger": {"mode": "recurring"}},
    )
    with _firing([_streams], fresh=automation, away=(_MAC,)) as fx:
        await AutomationExecutor().execute(automation, _EXEC)

    assert fx.db.park_execution.await_args.kwargs["wait_seconds"] == COMPUTER_WAIT_CAP_SECONDS


@pytest.mark.asyncio
async def test_a_wait_for_the_computer_gives_way_to_the_next_firing():
    """Missed runs come back as one run: the next firing takes the wait over."""
    with _firing([_streams], fresh=_automation()) as fx:
        fx.db.settle_execution.return_value["settled_from"] = "waiting"
        await _sweep_parked(fx, _parked(superseded=True, reachable=True))

    fx.astream.assert_not_called()
    fx.credit.assert_not_awaited()
    assert _settled(fx)["to"] == "skipped"
    assert _settled(fx)["skip_reason"] == "computer_unreachable"
    assert _settled(fx)["strike"] is None
    fx.settled_webhook.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_wait_for_the_computer_ends_at_its_cap():
    # Home's machine still away, and no cloud computer for its stand-in.
    with _firing([_streams], fresh=_automation(), away=(_MAC,)) as fx:
        await _sweep_parked(fx, _parked(expired=True))

    fx.astream.assert_not_called()
    assert _settled(fx)["skip_reason"] == "computer_unreachable"


@pytest.mark.asyncio
async def test_a_firing_released_after_a_night_for_its_computer_still_waits_out_a_busy_thread():
    """The thread's wait is counted from the computer's return: one counted
    from the firing would be spent by the night, and the first look at a busy
    thread would skip the run."""
    clock = [0.0]
    pinned = _automation(thread_strategy="continue", conversation_thread_id="thread-1")
    with (
        _firing([_streams], fresh=pinned, busy=(False, True, True), away=(_MAC,)) as fx,
        # The module's clock only: the event loop keeps the real one.
        patch(f"{_MOD}.time", new=SimpleNamespace(monotonic=lambda: clock[0], time=time.time)),
    ):
        executor = AutomationExecutor()
        await executor.execute(pinned, _EXEC)
        clock[0] += 8 * 60 * 60
        # The sweep's release puts it back to pending and starts it again.
        await executor.execute(pinned, _EXEC)

    assert _wait_reasons(fx) == ["computer_unreachable", "thread_busy"]
    assert fx.astream.call_count == 1
    assert _left_to_run(fx) == fx.run_ids[0]


@pytest.mark.asyncio
async def test_a_turn_whose_computer_did_not_answer_is_skipped_not_struck():
    """Before its turn reached the ledger: three nights of a machine asleep
    must not switch the automation off."""
    from ptc_agent.core.sandbox.providers.ssh_errors import SSHConnectError

    try:
        raise RuntimeError("could not start") from SSHConnectError("not_connected", "asleep")
    except RuntimeError as e:
        refused = e
    with _firing([_loses(refused)], runs={0: None}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _settled(fx)["to"] == "skipped"
    assert _settled(fx)["skip_reason"] == "computer_unreachable"
    assert _settled(fx)["strike"] is None
    # The terminal event a channel clears its started notice on still goes.
    assert fx.settled_webhook.await_args.args[0] == "automation.failed"


@pytest.mark.asyncio
async def test_the_tunnel_gateway_down_is_not_the_users_computer_unreachable():
    """Our gateway's outage says nothing of the machine: the firing does not
    record that the user's computer could not be reached, and fails as an
    outage of ours, which never counts toward turning the automation off."""
    from ptc_agent.core.sandbox.providers.ssh_errors import SSHConnectError

    try:
        raise RuntimeError("could not start") from SSHConnectError(
            "gateway_unreachable", "The tunnel is not answering."
        )
    except RuntimeError as e:
        refused = e
    with _firing([_loses(refused)], runs={0: None}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _settled(fx).get("skip_reason") != "computer_unreachable"
    assert _settled(fx)["failure_reason"] == "server_error"
    assert _settled(fx)["strike"] is None


@pytest.mark.asyncio
async def test_a_machine_that_answered_and_refused_is_the_automations_failure():
    from ptc_agent.core.sandbox.providers.ssh_errors import SSHConnectError

    with _firing([_loses(SSHConnectError("auth_failed", "refused"))], runs={0: None}) as fx:
        await AutomationExecutor().execute(_automation(), _EXEC)

    assert _settled(fx)["to"] == "failed"
    assert _settled(fx)["strike"] == "count"


class TestARunReleasedLate:
    """A run that waited for its computer past when it was due tells its
    agent when that was, so time-bound work can say it is late."""

    @staticmethod
    def _row(due_ago, wait_reason="computer_unreachable"):
        from datetime import datetime, timezone

        return {
            "scheduled_at": datetime.now(timezone.utc) - due_ago,
            "wait_reason": wait_reason,
            "awaits_computer": "computer-1",
        }

    @pytest.mark.asyncio
    async def test_it_says_when_it_was_due_and_what_it_waited_for(self):
        from datetime import timedelta

        with patch(
            "src.server.database.computer.get_computer",
            new=AsyncMock(return_value={"name": "MacBook Pro"}),
        ):
            note = await computer_wait.late_note(
                {"timezone": "America/New_York"}, self._row(timedelta(hours=3))
            )

        assert note.startswith("This run was due at ")
        assert 'It waited for computer "MacBook Pro"' in note
        assert "say the run is late and work from current data" in note

    @pytest.mark.parametrize(
        ("due_ago_min", "wait_reason"),
        [(5, "computer_unreachable"), (180, None), (180, "thread_busy")],
        ids=["just late", "never waited", "waited for its thread"],
    )
    @pytest.mark.asyncio
    async def test_a_run_on_time_or_never_held_for_its_computer_says_nothing(
        self, due_ago_min, wait_reason
    ):
        from datetime import timedelta

        row = self._row(timedelta(minutes=due_ago_min), wait_reason)
        assert await computer_wait.late_note({}, row) is None


@pytest.fixture(autouse=True)
def _home_runs_at_home():
    """Home's turn runs on Home's own computer here; where it runs while that
    computer can't be reached is ``test_home_placement``'s."""
    with patch("src.server.services.home_placement.place_home_turn", new=AsyncMock(return_value=None)):
        yield
