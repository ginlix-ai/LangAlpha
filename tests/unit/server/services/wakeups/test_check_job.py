"""When a look wakes its thread, and what becomes of one that is cancelled,
refused or given up on."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import HTTPException

from src.server.services.wakeups import check_job
from src.server.services.checks.look import Verdict
from tests.unit.server.services.wakeups.rows import THREAD_ID, WAKEUP_ID, cron_row

ACCESS = "src.server.services.shared_workspaces.access.thread_access"
SPEC = {"ask": "Has X happened?"}
JOB = {
    "hook_outbox_id": "job-1", "attempts": 1,
    "payload": {"wakeup_id": WAKEUP_ID, "seq": 1, "user_id": "u_test"},
}
GOOD, BAD = {"seq": 1, "state": "quiet"}, {"seq": 2, "state": "failed"}


@pytest.mark.parametrize(
    ("state", "log", "last", "woke"),
    [
        ("quiet", [], False, False),
        ("quiet", [], True, True),
        ("wake", [], False, True),
        ("unsure", [], False, True),
        ("not_run", [GOOD], False, True),
        # A failure that never worked, or repeats, wakes; one among good looks waits.
        ("failed", [], False, True),
        ("failed", [GOOD], False, False),
        ("failed", [GOOD, BAD], False, True),
        ("failed", [BAD, GOOD], False, False),
        ("failed", [GOOD], True, True),
    ],
)
def test_what_wakes_the_thread(state, log, last, woke):
    assert check_job.wakes(Verdict(state, ""), log, last=last) is woke


@pytest.fixture
def world(monkeypatch):
    """The wakeup the job names, with what settling it was given."""
    row = cron_row(check_spec=SPEC, check_log=[], last_fired_seq=1)
    settled = AsyncMock(return_value=True)
    thread = {"conversation_thread_id": THREAD_ID, "workspace_id": "ws-1", "archived_at": None}
    monkeypatch.setattr("src.server.database.wakeups.read.get_wakeup", AsyncMock(return_value=row))
    monkeypatch.setattr("src.server.database.wakeups.fire.settle_check", settled)
    monkeypatch.setattr("src.server.database.conversation.get_thread_by_id", AsyncMock(return_value=thread))
    monkeypatch.setattr("src.server.database.workspace.get_workspace", AsyncMock(return_value={}))
    monkeypatch.setattr(ACCESS, AsyncMock())
    monkeypatch.setattr("src.server.services.features.user_feature_enabled", AsyncMock(return_value=True))
    monkeypatch.setattr("src.server.database.runs.outbox.extend_job_lease", AsyncMock(return_value=True))
    return row, settled


def _entry(settled) -> dict:
    (wakeup_id, seq, entry), _ = settled.await_args
    assert (wakeup_id, seq) == (WAKEUP_ID, 1)
    return entry


@pytest.mark.asyncio
async def test_a_quiet_look_is_logged_short_and_wakes_nobody(world, monkeypatch):
    _, settled = world
    monkeypatch.setattr(check_job, "_look", AsyncMock(return_value=Verdict("quiet", "x" * 900)))
    await check_job.execute_check(JOB)
    entry = _entry(settled)
    assert (entry["state"], entry["woke"], len(entry["note"])) == ("quiet", False, 500)


@pytest.mark.asyncio
async def test_cancelling_the_wakeup_stops_its_look_and_settles_nothing(world, monkeypatch):
    row, settled = world
    stopped = asyncio.Event()

    async def slow(*_):
        row["status"] = "cancelled"
        try:
            await asyncio.sleep(30)
        finally:
            stopped.set()

    monkeypatch.setattr(check_job, "_look", slow)
    monkeypatch.setattr(check_job, "_BEAT_S", 0.01)
    row["status"] = "armed"
    await asyncio.wait_for(check_job.execute_check(JOB), 5)
    assert stopped.is_set()
    settled.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_slot_already_settled_is_not_looked_at_again(world, monkeypatch):
    row, settled = world
    row["check_log"] = [{"seq": 1, "state": "quiet", "note": ""}]
    look = AsyncMock()
    monkeypatch.setattr(check_job, "_look", look)
    await check_job.execute_check(JOB)
    look.assert_not_awaited()
    settled.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_account_that_may_not_spend_is_not_charged_for_a_look(monkeypatch):
    look = AsyncMock()
    route = SimpleNamespace(owner_id="u_test")
    monkeypatch.setattr("src.server.services.thread_agent.thread_route", AsyncMock(return_value=(None, route)))
    monkeypatch.setattr("src.server.services.shared_workspaces.turn.TurnIdentity.of", AsyncMock())
    monkeypatch.setattr(check_job, "_refused", AsyncMock(return_value="Out of credits."))
    monkeypatch.setattr(check_job, "look", look)
    verdict = await check_job._look({"check_spec": SPEC}, 1, [], {"conversation_thread_id": THREAD_ID}, "u_test")
    assert verdict == Verdict("not_run", "Out of credits.")
    look.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_check_whose_claim_ran_out_is_left_to_be_claimed_again(world, monkeypatch):
    _, settled = world
    monkeypatch.setattr(check_job, "_look", lambda *_: asyncio.sleep(30))
    monkeypatch.setattr(check_job, "_BEAT_S", 0.01)
    monkeypatch.setattr("src.server.database.runs.outbox.extend_job_lease", AsyncMock(return_value=False))
    # A return would close the job with nobody having answered for its slot.
    with pytest.raises(RuntimeError, match="claim"):
        await asyncio.wait_for(check_job.execute_check(JOB), 5)
    settled.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("at", "answer", "by"),
    [
        ("src.server.database.workspace.get_workspace", {"return_value": None}, "workspace"),
        ("src.server.services.features.user_feature_enabled", {"return_value": False}, "disabled"),
        # A member who left the shared workspace, whose look would still run on its computer.
        (ACCESS, {"side_effect": HTTPException(404, "Thread not found")}, "disabled"),
    ],
)
async def test_a_wakeup_no_turn_may_start_for_is_ended_unlooked_at(world, monkeypatch, at, answer, by):
    _, settled = world
    look, ended = AsyncMock(), AsyncMock()
    monkeypatch.setattr(check_job, "_look", look)
    monkeypatch.setattr("src.server.services.wakeups.cancel.end_wakeup", ended)
    monkeypatch.setattr(at, AsyncMock(**answer))
    await check_job.execute_check(JOB)
    ended.assert_awaited_once_with(THREAD_ID, WAKEUP_ID, by)
    look.assert_not_awaited()
    settled.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_gate_that_gives_no_answer_is_asked_again_rather_than_waking(monkeypatch):
    monkeypatch.setattr(
        "src.server.services.account.read_standing", AsyncMock(side_effect=HTTPException(503, "try again"))
    )
    with pytest.raises(HTTPException):
        await check_job._refused(SimpleNamespace(recorded_as="u_test", shared=False), "u_test", SPEC)


@pytest.mark.asyncio
@pytest.mark.parametrize(("own", "byok"), [(True, True), (False, False), (None, True)])
async def test_the_credit_gate_is_told_who_pays_for_this_look(monkeypatch, own, byok):
    """A key of theirs for another model pays for nothing here."""
    gate = AsyncMock()
    monkeypatch.setattr("src.server.services.account.read_standing", AsyncMock(return_value=Mock()))
    monkeypatch.setattr("src.server.services.account.own_access", AsyncMock(return_value=SimpleNamespace(any=True)))
    monkeypatch.setattr("src.server.dependencies.usage_limits.enforce_credit_limit", gate)
    monkeypatch.setattr(check_job, "own_model", AsyncMock(return_value=own))
    assert await check_job._refused(SimpleNamespace(recorded_as="u_test", shared=False), "u_test", SPEC) is None
    gate.assert_awaited_once_with("u_test", byok=byok)


@pytest.mark.asyncio
@pytest.mark.parametrize(("log", "woke"), [([], True), ([{**GOOD, "seq": 0}], False)])
async def test_a_dead_check_is_answered_for_as_any_that_failed(world, monkeypatch, log, woke):
    row, settled = world
    row["check_log"] = log
    monkeypatch.setattr("src.server.database.wakeups.fire.dead_checks", AsyncMock(return_value=[{**row, "seq": 1}]))
    assert await check_job.settle_dead_checks() == 1
    assert (_entry(settled)["state"], _entry(settled)["woke"]) == ("failed", woke)
