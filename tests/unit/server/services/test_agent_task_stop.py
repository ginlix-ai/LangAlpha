"""The main agent's stop on the server side: stamped as the agent's before
anyone cancels, waited on until the run ends unless the caller waits on its
own writer, and left to the user when their stop got there first; steers left
waiting never resume a stopped task; and the agent's follow-up is sent as Send
now."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.status import AGENT_STOP_ERROR_TYPE, CREDIT_STOP_ERROR_TYPE
from src.server.services import cancel_dispatch
from src.server.services.report_back import task_steer

_SR = "src.server.database.runs.subagent_runs"
_SETTLED = "src.server.services.report_back.steer.wait_run_settled"
_AGENT_FAILURE = {"error": "stopped by the agent", "error_type": AGENT_STOP_ERROR_TYPE}
_STAMPED = {"status": "in_progress", "failure": _AGENT_FAILURE}


async def _run_stop(
    *, active, intent_state="requested", run=_STAMPED, latest=None, settled=True, wait=True
):
    with (
        patch(f"{_SR}.get_active_task_run", new=AsyncMock(return_value=active)),
        patch(
            f"{_SR}.request_task_run_cancel",
            new=AsyncMock(return_value={"state": intent_state, "run": run}),
        ) as stamp,
        patch(f"{_SR}.get_latest_run_statuses", new=AsyncMock(return_value=latest or {})),
        patch.object(cancel_dispatch, "_cancel_subagent_task", new=AsyncMock()) as cancel,
        patch(_SETTLED, new=AsyncMock(return_value=settled)) as wait_settled,
    ):
        outcome = await cancel_dispatch.stop_subagent_task_for_agent("t-1", "k7Xm2p", wait=wait)
    return outcome, stamp, cancel, wait_settled


@pytest.mark.asyncio
async def test_the_agents_stop_is_stamped_as_its_own_then_waited_on():
    outcome, stamp, cancel, wait_settled = await _run_stop(active={"task_run_id": "tr-1"})

    assert outcome == "stopped"
    stamp.assert_awaited_once_with("tr-1", thread_id="t-1", failure=_AGENT_FAILURE)
    cancel.assert_awaited_once_with("t-1", "k7Xm2p", "tr-1")
    wait_settled.assert_awaited_once_with("tr-1", task=True)


@pytest.mark.asyncio
async def test_a_caller_waiting_on_its_own_writer_gets_stopping_at_once():
    outcome, _, cancel, wait_settled = await _run_stop(active={"task_run_id": "tr-1"}, wait=False)

    assert outcome == "stopping"
    cancel.assert_awaited_once()
    wait_settled.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_run_still_winding_down_answers_stopping():
    outcome, *_ = await _run_stop(active={"task_run_id": "tr-1"}, settled=False)

    assert outcome == "stopping"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("latest", "expected"),
    [
        ({"k7Xm2p": "cancelled"}, "already_stopped"),
        ({"k7Xm2p": "completed"}, "already_finished"),
        (None, "not_found"),
    ],
)
async def test_a_task_with_no_live_run_is_not_stopped(latest, expected):
    outcome, stamp, cancel, _ = await _run_stop(active=None, latest=latest)

    assert outcome == expected
    stamp.assert_not_awaited()
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_run_that_ended_before_the_stamp_is_not_cancelled():
    outcome, _, cancel, _ = await _run_stop(
        active={"task_run_id": "tr-1"},
        intent_state="already_terminal",
        run={"status": "completed", "failure": None},
    )

    assert outcome == "already_finished"
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_stop_the_user_is_already_making_is_theirs():
    outcome, _, cancel, _ = await _run_stop(
        active={"task_run_id": "tr-1"},
        intent_state="already_requested",
        run={"status": "in_progress", "failure": None},
    )

    assert outcome == "already_stopped"
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_agents_own_earlier_stamp_is_carried_through():
    """A retry after a stop that failed past its stamp finishes that stop."""
    outcome, _, cancel, _ = await _run_stop(
        active={"task_run_id": "tr-1"}, intent_state="already_requested"
    )

    assert outcome == "stopped"
    cancel.assert_awaited_once_with("t-1", "k7Xm2p", "tr-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error_type", "reason"),
    [(None, "stopped"), (AGENT_STOP_ERROR_TYPE, "stopped"), (CREDIT_STOP_ERROR_TYPE, None)],
)
async def test_steers_waiting_on_a_stopped_task_do_not_resume_it(error_type, reason):
    """Only an explicit resume undoes a stop; a message left waiting from
    before it goes back instead."""
    with (
        patch(f"{_SR}.get_task", new=AsyncMock(return_value={"subagent_type": "research"})),
        patch(
            f"{_SR}.get_latest_run_details",
            new=AsyncMock(
                return_value={"k7Xm2p": {"status": "cancelled", "error_type": error_type}}
            ),
        ),
    ):
        assert await task_steer.steers_cannot_resume("t-1", "k7Xm2p") == reason


def test_the_agents_follow_up_is_marked_send_now():
    kwargs = dict(content="c", sender="agent", task_id="k7Xm2p", task_run_id="tr-1", input_id="i-1")

    assert task_steer.task_steer_payload(**kwargs, send_now=True)["send_now"] is True
    assert "send_now" not in task_steer.task_steer_payload(**kwargs)
