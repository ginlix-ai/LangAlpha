"""Idle compaction's arming and claiming (``services.idle_compaction``): when a
completed turn's firing comes, why one is not armed, and that a worker never
holds more firings than its cap.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config.agent import Admitted, CompactionConfig, IdleCompactConfig
from src.config import features
from src.server.services import idle_compaction
from src.server.services.idle_compaction import Firing, IdleCompactionSweeper, arm_after_turn, plan_firing, start_sweeper
from src.server.services.llm.config import apply_compaction
from src.llms.preferences import Tuning
from src.config.models import FeatureFlagOverride

T = 1_000_000.0
SETTINGS = CompactionConfig()
LEAD = SETTINGS.idle_compact.lead_seconds


def _feature(monkeypatch, on: bool) -> None:
    """The deployment's ``features:`` entry for idle_compaction."""
    config = features.get_infrastructure_config()
    overrides = {**config.features, "idle_compaction": FeatureFlagOverride(enabled=on)}
    monkeypatch.setattr(
        features,
        "get_infrastructure_config",
        lambda: config.model_copy(update={"features": overrides}),
    )


@pytest.fixture(autouse=True)
def feature_on(monkeypatch):
    """The deployment turned the idle_compaction feature on."""
    _feature(monkeypatch, True)


def _at(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, UTC)


def _clock(**fields) -> dict:
    return {"requested_at": T, "tail_requested_at": T - 600, "digest": "d", **fields}


def _answer(**fields) -> dict:
    """What the turn's answer resolved for the user (``answer_reading``)."""
    return {"threshold": 500_000, "floor_tokens": 100_000, "cold_tokens": 300_000, "idle_tokens": 300_000, **fields}


def _plan(
    clock: dict | None = None, *, answer: dict | None = None, tokens: int = 200_000, stop_at: datetime | None = None
):
    return plan_firing(clock or _clock(), answer or _answer(), tokens=tokens, answered_at=T, stop_at=stop_at, lead=LEAD)


def test_a_rebuild_fires_lead_seconds_before_the_last_answers_entry_expires():
    assert _plan() == Firing("I1", _at(T + 3600 - LEAD), _at(T + 3600 - 300))


def test_from_cold_tokens_the_summary_keeping_the_tail_fires_off_its_older_entry():
    assert _plan(tokens=350_000) == Firing("I2", _at(T - 600 + 3600 - LEAD), _at(T - 600 + 3600 - 300))
    assert _plan(_clock(tail_requested_at=None), tokens=350_000).kind == "I1"


def test_a_slot_inside_the_reading_pause_falls_to_the_newer_entry_or_to_none():
    """Two thirds of the gap between the answer and the slot: a closer slot
    is a pause to read the answer, whose next message finds the cache warm."""
    assert _plan(_clock(tail_requested_at=T - 1_200), tokens=350_000).kind == "I1"
    assert _plan(_clock(requested_at=T - 1_000)) == "reading_pause"


def test_a_firing_comes_before_the_computers_idle_stop_or_not_at_all():
    gap = (3600 - LEAD) * 2 / 3
    assert _plan(stop_at=_at(T + gap + 300)).fire_at == _at(T + gap)
    assert _plan(stop_at=_at(T + gap + 299)) == "idle_stop"


def test_no_firing_at_the_threshold_or_under_the_floor():
    assert _plan(tokens=500_000) == "over_threshold"
    assert _plan(tokens=99_999) == "under_floor"


def test_a_user_who_turned_off_the_summary_after_a_break_gets_only_a_rebuild():
    """cold_compaction off resolves the turn's cold_tokens, and with them its
    idle_tokens, to 0, whatever idle_compact.threshold_tokens says."""
    off = _answer(cold_tokens=0, idle_tokens=0)
    assert _plan(answer=off, tokens=350_000).kind == "I1"
    assert _plan(answer=_answer(cold_tokens=0, idle_tokens=0, floor_tokens=0), tokens=350_000) == "under_floor"


@pytest.mark.parametrize("threshold_tokens", [None, 200_000])
def test_the_idle_threshold_resolves_to_0_with_the_summary_after_a_break_off(threshold_tokens):
    config = SimpleNamespace(
        compaction=CompactionConfig(idle_compact=IdleCompactConfig(threshold_tokens=threshold_tokens))
    )
    assert config.compaction.idle_tokens == (threshold_tokens or 300_000)

    apply_compaction(config, Tuning(cold_compaction=False), None)

    assert config.compaction.idle_tokens == 0


def test_the_idle_threshold_defaults_to_cold_compact_tokens():
    assert CompactionConfig(cold_compact_tokens=250_000).idle_tokens == 250_000
    assert CompactionConfig(idle_compact=IdleCompactConfig(threshold_tokens=180_000)).idle_tokens == 180_000


def test_a_summary_keeping_the_tail_arms_from_the_idle_threshold_alone():
    """Apart from cold_compact_tokens: here the cold threshold (400k) is never
    reached, and nothing else would arm (no floor)."""
    apart = _answer(cold_tokens=400_000, idle_tokens=300_000, floor_tokens=0)
    assert _plan(answer=apart, tokens=299_999) == "under_floor"
    assert _plan(answer=apart, tokens=300_000).kind == "I2"
    assert _plan(answer=apart, tokens=350_000).kind == "I2"


# -- arming after a completed turn --------------------------------------------


def _saved(clock: dict | None, *, answer: dict | None = None, pending_writes=()) -> SimpleNamespace:
    values = {
        "_cached_input_tokens": 200_000,
        "_cached_output_tokens": 0,
        "_last_model_response_at": T,
        "_last_answer": answer or _answer(),
    }
    if clock is not None:
        values["_idle_clock"] = clock
    return SimpleNamespace(checkpoint={"channel_values": values}, pending_writes=list(pending_writes))


@pytest.fixture
def armed():
    """The reads an arm makes, for run-1 on a running machine the user
    brings (``computer``, whose idle stop is ``stop``), and the table it
    writes."""
    latest = AsyncMock(return_value={"conversation_response_id": "run-1", "run_seq": 7, "created_at": _at(T - 60)})
    saver = SimpleNamespace(aget_tuple=AsyncMock(return_value=_saved(_clock())))
    arm, disarm = AsyncMock(), AsyncMock()
    state = SimpleNamespace(computer={"status": "running", "kind": "ssh"}, stop=None)
    with (
        patch("src.server.runtime.agent_config", SimpleNamespace(compaction=SETTINGS)),
        patch("src.server.database.runs.lifecycle.get_latest_attempt", latest),
        patch(
            "src.server.database.conversation.threads_read.get_thread_branch_read",
            AsyncMock(return_value=SimpleNamespace(checkpoint_id="cp-1", fork=None)),
        ),
        patch("src.server.utils.checkpoint_helpers.get_checkpointer", return_value=saver),
        patch(
            "src.server.database.computer.get_computer_for_workspace",
            AsyncMock(side_effect=lambda workspace_id: state.computer),
        ),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=SimpleNamespace(
                idle_stop_window=lambda computer: SimpleNamespace(stop_at=state.stop) if state.stop else None
            ),
        ),
        patch.object(idle_compaction.idle_db, "arm", arm),
        patch.object(idle_compaction.idle_db, "disarm", disarm),
    ):
        yield SimpleNamespace(latest=latest, saver=saver, arm=arm, disarm=disarm, state=state)


JOB = {"payload": {"thread_id": "t-1", "run_id": "run-1", "user_id": "u-1", "workspace_id": "ws-1"}}


@pytest.mark.asyncio
async def test_a_saved_side_chat_does_not_spend_on_an_idle_summary(armed):
    with patch(
        "src.server.database.conversation.threads_read.get_thread_branch_read",
        AsyncMock(return_value=SimpleNamespace(fork={"kind": "side_chat"})),
    ):
        await arm_after_turn(JOB)
    armed.saver.aget_tuple.assert_not_awaited()
    armed.arm.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_completed_turn_arms_its_firing_on_the_checkpoint_it_committed(armed):
    await arm_after_turn(JOB)

    armed.arm.assert_awaited_once_with(
        "t-1",
        kind="I1",
        fire_at=_at(T + 3600 - LEAD),
        deadline=_at(T + 3600 - 300),
        base_checkpoint_id="cp-1",
        armed_by_run_id="run-1",
        armed_run_seq=7,
        user_id="u-1",
    )
    armed.disarm.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_the_idle_sweep_stops_is_armed_as_if_it_never_stopped(armed):
    """It stops long before any firing, which starts it instead; a stopped
    one is armed too."""
    armed.state.computer = {"status": "stopped", "kind": "e2b"}
    armed.state.stop = _at(T + 900)

    await arm_after_turn(JOB)

    assert armed.arm.await_args.kwargs["fire_at"] == _at(T + 3600 - LEAD)


@pytest.mark.asyncio
async def test_with_start_computer_off_its_idle_stop_comes_first_and_nothing_is_armed(armed, caplog):
    caplog.set_level("INFO")
    settings = SETTINGS.model_copy(update={"idle_compact": IdleCompactConfig(start_computer=False)})
    armed.state.computer = {"status": "running", "kind": "e2b"}
    armed.state.stop = _at(T + 900)

    with patch("src.server.runtime.agent_config", SimpleNamespace(compaction=settings)):
        await arm_after_turn(JOB)
        armed.state.computer = {"status": "stopped", "kind": "e2b"}
        await arm_after_turn(JOB)

    armed.arm.assert_not_awaited()
    assert "idle=skip reason=idle_stop" in caplog.text and "reason=computer_stopped" in caplog.text


@pytest.mark.parametrize(
    ("computer", "on", "starts"),
    [
        ({"kind": "e2b"}, True, True),
        ({"kind": "daytona"}, True, True),
        ({"kind": "e2b"}, False, False),
        ({"kind": "daytona", "is_always_on": True}, True, False),
        ({"kind": "ssh"}, True, False),
        ({"kind": "no-such-provider"}, True, False),
    ],
)
def test_a_firing_starts_only_a_computer_the_idle_sweep_stops(computer, on, starts):
    settings = SETTINGS.model_copy(update={"idle_compact": IdleCompactConfig(start_computer=on)})

    assert idle_compaction.starts_computer(computer, settings) is starts


@pytest.mark.asyncio
async def test_a_claude_code_thread_whose_cli_runs_elsewhere_arms_whatever_its_computer_does(armed):
    """Its compaction needs only the computer its CLI runs on: the
    workspace's, stopped, is neither read nor started, start_computer off."""
    settings = SETTINGS.model_copy(update={"idle_compact": IdleCompactConfig(start_computer=False)})
    values = armed.saver.aget_tuple.return_value.checkpoint["channel_values"]
    values["_claude_code_rules"] = {"requested_at": T, "at": T}
    armed.state.computer = {"status": "stopped", "kind": "e2b"}
    timed = AsyncMock(return_value=Firing("CC", _at(T + 3600 - LEAD), _at(T + 3600 - 300)))
    off = AsyncMock(return_value=True)
    with (
        patch("src.server.runtime.agent_config", SimpleNamespace(compaction=settings)),
        patch.object(idle_compaction, "cli_off_computer", off),
        patch.object(idle_compaction, "_claude_code_firing", timed),
        patch("src.server.database.computer.get_computer_for_workspace", AsyncMock()) as computer,
    ):
        await arm_after_turn(JOB)

    off.assert_awaited_once_with("u-1", "ws-1")
    computer.assert_not_awaited()
    assert timed.await_args.kwargs["stop_at"] is None
    assert armed.arm.await_args.kwargs["kind"] == "CC"


@pytest.mark.asyncio
async def test_an_api_threads_arm_never_asks_where_claude_code_runs(armed):
    off = AsyncMock(return_value=True)
    with patch.object(idle_compaction, "cli_off_computer", off):
        await arm_after_turn(JOB)

    off.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("admitted", "off"),
    [(Admitted(saved="saved_token", cli_computer="c-9"), True), (Admitted(saved="saved_token"), False), (None, False)],
    ids=["picked-own-computer", "workspaces-own-computer", "refused-there"],
)
async def test_a_cli_runs_off_the_workspaces_computer_as_its_firings_admission_places_it(admitted, off):
    with (
        patch("src.server.services.claude_code.hosted.cli_placement", AsyncMock(return_value="where")),
        patch("src.server.services.llm.claude_code.admitted_there", AsyncMock(return_value=admitted)) as there,
    ):
        assert await idle_compaction.cli_off_computer("u-1", "ws-1") is off

    there.assert_awaited_once_with("u-1", "where")


@pytest.mark.asyncio
async def test_where_claude_code_runs_unread_counts_as_on_the_workspaces_computer():
    with patch("src.server.services.claude_code.hosted.cli_placement", AsyncMock(side_effect=RuntimeError("db"))):
        assert await idle_compaction.cli_off_computer("u-1", "ws-1") is False


@pytest.mark.asyncio
async def test_with_the_feature_off_a_job_arms_nothing_and_reads_nothing(armed, monkeypatch):
    _feature(monkeypatch, False)

    await arm_after_turn(JOB)

    armed.latest.assert_not_awaited()
    armed.arm.assert_not_awaited()
    armed.disarm.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_the_feature_off_no_sweeper_starts(monkeypatch):
    sweeper = IdleCompactionSweeper()
    monkeypatch.setattr(IdleCompactionSweeper, "_instance", sweeper)
    _feature(monkeypatch, False)

    assert await start_sweeper(AsyncMock()) is False
    assert sweeper._task is None

    _feature(monkeypatch, True)
    assert await start_sweeper(AsyncMock()) is True
    assert sweeper._task is not None
    await sweeper.stop()


@pytest.mark.asyncio
async def test_a_job_that_runs_after_a_later_turn_leaves_that_turns_firing(armed):
    armed.latest.return_value = {"conversation_response_id": "run-2", "run_seq": 8, "created_at": _at(T)}

    await arm_after_turn(JOB)

    armed.arm.assert_not_awaited()
    armed.disarm.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_that_leaves_nothing_to_fire_drops_the_earlier_turns_firing(armed, caplog):
    caplog.set_level("INFO")
    armed.saver.aget_tuple.return_value = _saved(_clock(), answer=_answer(threshold=100_000))
    await arm_after_turn(JOB)
    armed.saver.aget_tuple.return_value = _saved(None)
    await arm_after_turn(JOB)
    armed.saver.aget_tuple.return_value = _saved(_clock(requested_at=T - 120))
    await arm_after_turn(JOB)

    assert [call.args for call in armed.disarm.await_args_list] == [("t-1", 7)] * 3
    armed.arm.assert_not_awaited()
    assert "idle=skip reason=over_threshold" in caplog.text and "reason=stale_clock" in caplog.text
    assert "no_clock" not in caplog.text


# -- claiming ------------------------------------------------------------------


@pytest.fixture
def table(monkeypatch):
    """The firings a sweep finds: ``expired`` past their deadline, and as many
    due as it asks for."""
    rows = SimpleNamespace(expired=[])
    rows.drop_expired = AsyncMock(side_effect=lambda: rows.expired)
    rows.claim_due = AsyncMock(side_effect=lambda limit: [{"thread_id": f"t-{n}", "kind": "I1"} for n in range(limit)])
    monkeypatch.setattr(idle_compaction.idle_db, "drop_expired", rows.drop_expired)
    monkeypatch.setattr(idle_compaction.idle_db, "claim_due", rows.claim_due)
    return rows


@pytest.mark.asyncio
async def test_a_worker_claims_no_more_firings_than_its_cap(table):
    released = asyncio.Event()
    claimed = table.claim_due
    sweeper = IdleCompactionSweeper()
    sweeper._fire = lambda row: released.wait()

    assert await sweeper.sweep_once() == idle_compaction.MAX_FIRINGS
    assert await sweeper.sweep_once() == 0
    claimed.assert_awaited_once_with(idle_compaction.MAX_FIRINGS)
    released.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert await sweeper.sweep_once() == idle_compaction.MAX_FIRINGS


@pytest.mark.asyncio
async def test_a_firing_that_ends_wakes_the_sweep_for_its_slot(table):
    sweeper = IdleCompactionSweeper()
    sweeper._fire = AsyncMock()

    await sweeper.sweep_once()
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert sweeper._wake.is_set()


@pytest.mark.asyncio
async def test_firings_past_their_deadline_are_dropped_unclaimed_and_logged(table, caplog):
    caplog.set_level("INFO")
    table.expired = [{"thread_id": "t-old", "kind": "I2"}]
    sweeper = IdleCompactionSweeper()
    sweeper._fire = AsyncMock()

    await sweeper.sweep_once()

    assert "idle=discard reason=past_deadline kind=I2 thread_id=t-old" in caplog.text


@pytest.mark.asyncio
async def test_a_claim_that_returns_after_a_stop_starts_nothing(table, caplog):
    caplog.set_level("INFO")
    sweeper = IdleCompactionSweeper()
    sweeper._fire = AsyncMock()

    async def claim(limit):
        sweeper._stopping.set()
        return [{"thread_id": "t-1", "kind": "I1"}]

    table.claim_due.side_effect = claim

    assert await sweeper.sweep_once() == 0
    sweeper._fire.assert_not_called()
    assert "idle=discard reason=shutdown kind=I1 thread_id=t-1" in caplog.text


@pytest.mark.asyncio
async def test_a_claude_code_arm_reads_the_sessions_pin_in_the_threads_scope(monkeypatch):
    """An unchanged bot's session is not due a move, as its turn start would
    find; one whose switches changed since is, at once."""
    from harness.agent.prompts import release
    from harness.agent.subagents.ceiling import ToolCeiling
    from src.server.services.agent_profiles import EVERY_PART, TurnScope

    bot = TurnScope(None, ToolCeiling.of(["web"], None))
    with bot.bound():
        recorded = release.configuration()
    stamp = _at(T).isoformat().replace("+00:00", "Z")
    usage = {"input_tokens": 10, "cache_read_input_tokens": 990, "cache_creation_input_tokens": 0, "output_tokens": 0,
             "cache_creation": {"ephemeral_1h_input_tokens": 10}}
    pin = {"system_prompt": "p", "tools": [], "source_digest": release.source_digest(),
           "prompt_version": release.prompt_version(), "configuration": recorded}
    session = {"session_id": "s", "pinned": pin, "entries": [{"type": "assistant", "timestamp": stamp, "message": {"usage": usage}}]}
    scope = AsyncMock(return_value=bot)
    monkeypatch.setattr("src.server.services.agent_profiles.read_thread_scope", scope)
    monkeypatch.setattr("src.server.utils.checkpoint_helpers.read_claude_session", AsyncMock(return_value=session))
    rules = {"threshold": 300_000, "floor_tokens": 150_000, "requested_at": T, "at": T}

    assert await idle_compaction._claude_code_firing("t-1", "cp-1", rules, stop_at=None, lead=LEAD) == "under_cold"
    scope.return_value = EVERY_PART
    firing = await idle_compaction._claude_code_firing("t-1", "cp-1", rules, stop_at=None, lead=LEAD)
    assert firing.kind == "CC"
