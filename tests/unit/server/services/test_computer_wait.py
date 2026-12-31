"""A turn whose computer is away: tried again for a minute, then parked."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.core.sandbox.providers.ssh_errors import (
    SSHConnectError,
    TunnelAway,
    TunnelAwayReason,
)
from harness.core.sandbox.runtime import SandboxHostUnavailableError
from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    COMPUTER_WAIT_META,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
    RESUMED_LOST_META,
    WAITED_META,
    is_computer_lost_stop,
    waited_for_computer,
)
from src.server.handlers.chat.computer_acquire import (
    ParkedForComputer,
    StoppedAwaitingComputer,
    acquire_session,
)
from src.server.models.chat import ChatRequest
from src.server.services import computer_wait, computer_wait_actions
from src.server.services.computer_wait import (
    ComputerWait,
    retry_gaps,
    sent_beside,
    waitable,
)
from src.server.services.computer_watch import TurnComputerWatch
from src.server.services.runs.pending_input import pending_input_stamp


def _away(code="not_connected", reason: TunnelAwayReason | None = None) -> Exception:
    """The failure an acquire raises for a machine that did not answer, which
    need not name it."""
    away = TunnelAway(reason=reason) if reason else None
    cause = SSHConnectError(code, "studio is not connected.", away=away)
    failure = SandboxHostUnavailableError("sb-1", str(cause))
    failure.__cause__ = cause
    return failure


class _Clock:
    """Sleeps pass at once and are kept; a try may take time of its own."""

    def __init__(self) -> None:
        self.now, self.slept = 100.0, []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    clock = _Clock()
    monkeypatch.setattr(computer_wait, "time", SimpleNamespace(monotonic=clock.monotonic))
    return clock


@pytest.mark.parametrize(
    ("failure", "waits"),
    [
        (_away(), True),
        (_away("unreachable"), True),
        (_away("gateway_unreachable"), True),
        (_away(reason=TunnelAwayReason.ASLEEP), True),
        # Its owner took it off the account, paired it elsewhere or has to fix it.
        (_away(reason=TunnelAwayReason.REMOVED), False),
        (_away(reason=TunnelAwayReason.BLOCKED), False),
        (_away("paired_elsewhere"), False),
        (_away("auth_failed"), False),
        # Back, and its Python will not install: waiting brings nothing.
        (_away("install_failed"), False),
        (RuntimeError("no such workspace"), False),
    ],
)
def test_only_a_machine_that_may_come_back_by_itself_is_waited_for(failure, waits):
    assert (waitable(failure) is not None) is waits


def test_a_machine_is_tried_for_a_minute_less_and_less_often():
    gaps = list(retry_gaps(waitable(_away())))
    assert gaps[:5] == [1.0, 2.0, 4.0, 8.0, 10.0]
    assert sum(gaps) == computer_wait.RETRY_FOR_S


def test_the_minute_counts_the_time_the_tries_take(clock):
    """A machine that says nothing holds each try to its timeout."""
    gaps = 0
    for gap in retry_gaps(waitable(_away("unreachable"))):
        gaps += 1
        clock.now += gap + 25
    assert gaps == 3


def test_a_machine_that_said_it_sleeps_is_not_tried_again():
    assert list(retry_gaps(waitable(_away(reason=TunnelAwayReason.ASLEEP)))) == []


# ─── The acquire ──────────────────────────────────────────────────────


class _Manager:
    def __init__(self, stopped: asyncio.Event) -> None:
        self._stopped = stopped

    def awaiting_computer(self, *_):
        manager = MagicMock()
        manager.__enter__ = lambda _self: self._stopped
        manager.__exit__ = lambda *_: False
        return manager


async def _acquire(outcomes, wait: ComputerWait, *, stopped=None):
    """Every frame's status and the session, of an acquire whose tries end as
    ``outcomes``, the last one repeating."""
    left = list(outcomes)

    async def once(*_args, **_kwargs):
        outcome = left.pop(0) if len(left) > 1 else left[0]
        if isinstance(outcome, Exception):
            raise outcome
        yield outcome

    offline = AsyncMock(return_value="offline session")
    seen: list = []
    on = AsyncMock(return_value={"computer_id": "c-1"})
    with (
        patch("src.server.handlers.chat.computer_acquire._acquire_once", once),
        patch("src.server.handlers.chat.computer_acquire.get_computer_for_workspace", on),
    ):
        async for frame in acquire_session(
            _Manager(stopped or asyncio.Event()),
            SimpleNamespace(offline_session=offline),
            thread_id="t-1", run_id="r-1", workspace_id="w-1", runs_in="w-1",
            user_id="u-1", needs_startup=True, skills_signature=None, shared=False,
            wait=wait,
        ):
            if isinstance(frame, str) and frame.startswith("id:"):
                data = json.loads(frame.split("data: ")[1])
                seen.append((data["status"], data.get("computer_id")))
            else:
                seen.append(frame)
    return seen


@pytest.fixture
def quick(clock, monkeypatch):
    """Short gaps, counted alone: the clock stands still, so a slow machine
    does not run out of tries."""
    monkeypatch.setattr(computer_wait, "RETRY_FOR_S", 0.02)
    monkeypatch.setattr(computer_wait, "RETRY_GAPS_S", (0.005,))


def _wait(**kwargs) -> ComputerWait:
    return ComputerWait.begin(**{"parks": True, "continues": None, **kwargs})


@pytest.mark.asyncio
async def test_a_machine_back_within_the_minute_takes_the_turn(quick):
    wait, session = _wait(), object()
    seen = await _acquire([_away(), _away(), session], wait)
    assert seen == [("waiting", "c-1"), ("waiting", "c-1"), ("ready", None), session]
    assert not wait.parked


@pytest.mark.asyncio
async def test_a_machine_still_away_parks_the_turn(quick):
    wait = _wait()
    with pytest.raises(ParkedForComputer):
        await _acquire([_away()], wait)
    assert wait.parked
    stop = wait.stop_metadata()
    assert is_computer_lost_stop({"status": "cancelled", "metadata": stop})
    assert stop[COMPUTER_WAIT_META] | {"since": None} == {
        "since": None, "tries": 1, "code": "not_connected", "computer_id": "c-1",
    }


@pytest.mark.asyncio
async def test_a_turn_that_may_not_park_fails_as_its_machine_did(quick):
    failure = _away()
    with pytest.raises(SandboxHostUnavailableError) as raised:
        await _acquire([failure], _wait(parks=False))
    assert raised.value is failure


@pytest.mark.asyncio
async def test_a_refusal_after_a_drop_is_not_waited_for(quick):
    """The machine came back paired to another account."""
    wait = _wait()
    with pytest.raises(SandboxHostUnavailableError):
        await _acquire([_away(), _away("paired_elsewhere")], wait)
    assert not wait.parked


@pytest.mark.asyncio
async def test_an_answer_without_the_computer_starts_offline_at_once():
    wait = _wait(without_computer=True)
    assert (await _acquire([_away()], wait))[-1] == "offline session"
    assert wait.offline and not wait.parked


@pytest.mark.asyncio
async def test_a_stop_during_the_minute_ends_it():
    stopped = asyncio.Event()
    stopped.set()
    with pytest.raises(StoppedAwaitingComputer):
        await _acquire([_away()], _wait(), stopped=stopped)


# ─── What the turn that ran is told ───────────────────────────────────


def _waiting_run(
    minutes: float = 0, *, unsent: bool = True, before: float = 0, **metadata
) -> dict:
    """A run stopped for its computer ``minutes`` ago; ``unsent`` before its
    message reached the agent, which had waited ``before`` that run."""
    since = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    return {
        "conversation_response_id": "r-0",
        "conversation_thread_id": "t1",
        "user_id": "u-1",
        "turn_index": 3,
        "status": "cancelled",
        "cancel_requested_at": since,
        "metadata": {
            "cancelled_by_user": False,
            RESTART_INTERRUPTED_META: True,
            RESTART_REASON_META: COMPUTER_LOST_REASON,
            COMPUTER_WAIT_META: {
                "since": since.isoformat(), "tries": 1, "code": "not_connected",
                "computer_id": "c-1",
            },
            WAITED_META: before * 60,
            **({"pending_input": {"checkpoint_id": None}} if unsent else {}),
            **metadata,
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(("minutes", "shown"), [(130, True), (1, False)])
async def test_a_message_that_waited_long_says_so_under_it(monkeypatch, minutes, shown):
    wait = _wait(continues=_waiting_run(minutes))
    then, stamp = AsyncMock(), AsyncMock()
    monkeypatch.setattr(computer_wait_actions.rr_db, "take_over_wait", AsyncMock(return_value=True))
    with patch("src.server.database.conversation.queries.set_run_query_metadata", stamp):
        await wait.in_start("r-1", then)("conn")
    then.assert_awaited_once_with("conn")
    assert stamp.await_count == int(shown)
    if shown:
        conn, run_id, key, value = stamp.await_args.args
        assert (conn, run_id, key) == ("conn", "r-1", COMPUTER_WAIT_META)
        # Its workspace may be on another computer by now.
        assert value["computer_id"] == "c-1"
        assert 0 <= value["waited_s"] - minutes * 60 < 5


_ASKED = {WAITED_META: 660}


@pytest.mark.parametrize(
    ("before", "asks"),
    # Built as the test runs: a suite collected minutes ago would age them.
    [
        (lambda: {"continues": _waiting_run(11)}, True),
        (lambda: {"continues": _waiting_run(2)}, False),
        # Its last tries of the computer may take it past ten.
        (lambda: {"continues": _waiting_run(9.5)}, True),
        # It waited its turn behind the one that waited.
        (lambda: {"waited": timedelta(minutes=11)}, True),
        (lambda: {"waited": timedelta(minutes=2)}, False),
        # Nine minutes behind another, then three on this computer.
        (lambda: {"continues": _waiting_run(3, before=9)}, True),
        (lambda: {"continues": _waiting_run(3, before=2)}, False),
        # The same, with the drop partway through its work.
        (lambda: {"continues": _waiting_run(3, before=9, unsent=False)}, True),
        # An edit of the waiting message asks for something new.
        (lambda: {"latest": _waiting_run(11)}, False),
        # The agent asked something first, and this turn is the answer to it.
        (lambda: {"continues": {"status": "interrupted", "metadata": _ASKED}}, True),
        # Or a restart cut the turn short.
        (
            lambda: {"continues": {"status": "cancelled", "metadata": {
                **_ASKED, RESTART_INTERRUPTED_META: True}}},
            True,
        ),
        (lambda: {}, False),
    ],
    ids=["waited", "a_moment", "nearly", "behind_it", "behind_it_soon", "both", "both_soon", "both_midway", "edited", "answered", "restarted", "new"],
)
def test_orders_asked_for_long_ago_are_put_to_the_user(before, asks):
    wait = _wait(**before())
    assert wait.asks_orders is asks
    # On the run, for whatever goes on from it.
    ran = {"status": "interrupted", "metadata": wait.run_metadata()}
    assert _wait(continues=ran).asks_orders is asks


@pytest.mark.asyncio
@pytest.mark.parametrize("dispatched", [True, False])
async def test_a_hand_off_is_as_old_as_what_its_sender_was_asked(dispatched):
    """Its origin is the server's own word only on a dispatch."""
    from src.server.models.chat import ThreadOrigin

    latest = AsyncMock(return_value={"status": "in_progress", "metadata": _ASKED})
    sent = SimpleNamespace(
        origin=ThreadOrigin(type="agent", id="t-home"),
        waited_s=None, fork_from_turn=None, steer_job_id=None,
    )
    with patch("src.server.database.runs.lifecycle.get_latest_attempt", new=latest):
        waited = await computer_wait_actions.waited_already(sent, "t1", None, handed_off=dispatched)
    assert waited == timedelta(minutes=11 if dispatched else 0)


@pytest.mark.parametrize(
    ("continues", "resumes"),
    [
        # Nothing ran yet: the first drop of the work is still to come.
        (_waiting_run(5), False),
        (_waiting_run(5, unsent=False), True),
        # The resume of that work found the machine away before it began.
        (_waiting_run(5, **{RESUMED_LOST_META: True}), True),
    ],
)
def test_only_work_that_had_begun_counts_as_resumed(continues, resumes):
    wait = _wait(continues=continues)
    assert wait.run_metadata().get(RESUMED_LOST_META, False) is resumes


@pytest.mark.asyncio
@pytest.mark.parametrize(("code", "again"), [("unreachable", 0), ("not_connected", 3)])
async def test_a_parked_turn_tries_a_machine_that_never_calls_once(clock, code, again):
    """The clock tries it again; one that calls when it is back just did."""
    wait = _wait(continues=_waiting_run(30))
    assert len(list(wait.gaps(waitable(_away(code))))[:3]) == again


def test_the_servers_note_for_one_try_is_no_part_of_the_message():
    """Kept, each try of a long wait would add one more."""
    note = {"type": "directive", "content": "The turn waited 2 h", "this_try": True}
    assert sent_beside(_send("Hi", additional_context=[note])) == {}
    assert pending_input_stamp(_send("Hi", additional_context=[note])) == {
        "pending_input": {"checkpoint_id": None}
    }


# ─── A machine that drops mid-task ────────────────────────────────────


def _watch() -> TurnComputerWatch:
    return TurnComputerWatch(thread_id="t-1", run_id="r-1", pauses=True)


@pytest.fixture
def watch_clock(clock, monkeypatch):
    monkeypatch.setattr("src.server.services.computer_watch.asyncio.sleep", clock.sleep)
    return clock


@pytest.mark.asyncio
async def test_a_dropped_machine_is_back_once_it_answers(watch_clock):
    # Its first answer is a connection that died, which names no failure.
    reach = AsyncMock(side_effect=[RuntimeError("lost the connection"), _away(), None])
    assert await _watch().back(_away(), reach) is True
    assert watch_clock.slept == [1.0, 2.0, 4.0]


@pytest.mark.asyncio
async def test_one_that_answers_and_refuses_is_up(watch_clock):
    assert await _watch().back(_away(), AsyncMock(side_effect=_away("auth_failed"))) is True


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["not_connected", "gateway_unreachable"])
async def test_one_that_stays_away_is_given_a_minute(watch_clock, code):
    assert await _watch().back(_away(code), AsyncMock(side_effect=_away(code))) is False
    assert sum(watch_clock.slept) == computer_wait.RETRY_FOR_S


@pytest.mark.asyncio
async def test_a_machine_taken_off_the_account_does_not_pause_the_turn(watch_clock):
    removed = _away(reason=TunnelAwayReason.REMOVED)
    assert not _watch().pauses(removed)
    # Or found so while it was tried.
    watch = _watch()
    assert await watch.back(_away(), AsyncMock(side_effect=removed)) is False
    assert watch_clock.slept == [1.0] and not watch.pauses(_away())


@pytest.mark.asyncio
async def test_calls_that_failed_together_wait_as_one(quick):
    reach = AsyncMock(return_value=None)
    watch = _watch()
    assert await asyncio.gather(*(watch.back(_away(), reach) for _ in range(3))) == [True] * 3
    reach.assert_awaited_once()


def _send(text: str, **sent) -> ChatRequest:
    return ChatRequest(workspace_id="ws", messages=[{"role": "user", "content": text}], **sent)


@pytest.mark.asyncio
async def test_a_stop_ends_the_tries_with_the_last_call_that_waits(monkeypatch):
    monkeypatch.setattr("src.server.services.computer_watch.retry_gaps", lambda _: [3600])
    watch = _watch()
    calls = [asyncio.create_task(watch.back(_away(), AsyncMock())) for _ in range(2)]
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    calls[0].cancel()
    await asyncio.gather(calls[0], return_exceptions=True)
    tries = watch._waiting
    assert not tries.done()
    calls[1].cancel()
    await asyncio.sleep(0)
    # One that comes before the cancel lands has tries of its own.
    late = asyncio.create_task(watch.back(_away(), AsyncMock()))
    await asyncio.gather(calls[1], tries, return_exceptions=True)
    assert tries.cancelled() and not late.done()
    late.cancel()
    await asyncio.gather(late, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(("user", "by"), [("u-1", "user"), ("u-2", "member")])
async def test_a_stop_that_names_no_run_is_the_senders_or_a_members(monkeypatch, user, by):
    """What was queued behind the waiting turn goes back to its sender alone."""
    from src.server.services.shared_workspaces import turns

    waiting = {**_waiting_run(), "conversation_thread_id": "t1"}
    monkeypatch.setattr(turns.tl_db, "get_active_run", AsyncMock(return_value=None))
    monkeypatch.setattr(turns.rr_db, "waiting_run", AsyncMock(return_value=waiting))
    assert await turns.stop_target("t1", None, user) == ("r-0", by)


@pytest.mark.asyncio
async def test_a_stop_while_it_tries_again_gives_back_the_comments_that_waited(monkeypatch):
    """The try holds no comments of its own: an earlier send claimed them."""
    from src.server.handlers.chat.computer_acquire import close_without_computer

    stopped = _waiting_run(**{RESTART_INTERRUPTED_META: False, "cancelled_by_user": True})
    gave_back = AsyncMock()
    monkeypatch.setattr("src.server.services.artifacts.comments.give_back_waited", gave_back)
    await close_without_computer(
        SimpleNamespace(fail_open=AsyncMock(return_value=SimpleNamespace(run=stopped))),
        None, SimpleNamespace(append_run_end_event=AsyncMock()), "t1", "r-1",
        wait=_wait(continues=_waiting_run()), request=_send("Hi"),
    )
    gave_back.assert_awaited_once_with("t1", stopped)


def _view(symbol, **fields):
    return {
        "symbol": symbol, "timeframe": "1day", "theme": "dark", "from": "2026-01-02",
        "to": "2026-02-02", "width": 800, "height": 600, **fields,
    }


def test_a_waiting_message_keeps_a_layout_whose_main_window_is_empty():
    layout = {
        "id": "11111111-1111-4111-8111-111111111111", "linked": True,
        "windows": [None, ["2026-01-02", "2026-02-02"]],
    }
    request = _send("Hi", chart_views=[_view("NVDA", **{"from": None, "to": None}, layout=layout)])
    assert _send("Hi", chart_views=sent_beside(request)["chart_views"]) == request


def test_a_waiting_message_keeps_the_model_effort_and_speed_it_was_sent_at():
    picks = {"llm_model": "m-1", "reasoning_effort": "high", "speed": "flex"}
    assert sent_beside(_send("Hi", **picks)) == picks


def test_a_wait_tried_again_and_again_counts_each_minute_once():
    """Each try keeps the first ``since``, which its day is counted from."""
    now = datetime.now(timezone.utc)
    ago = lambda minutes: now - timedelta(minutes=minutes)  # noqa: E731
    run = {**_waiting_run(8), "created_at": ago(8)}
    for started in (6, 4, 2):
        with patch("src.server.contracts.status.datetime", wraps=datetime) as clock:
            clock.now.return_value = ago(started)
            waited = waited_for_computer(run)
        assert round(waited.total_seconds()) == (8 - started) * 60
        again = _waiting_run(8, before=8 - started)
        run = {**again, "created_at": ago(started)}
    assert timedelta(minutes=8) <= waited_for_computer(run) < timedelta(minutes=8, seconds=5)
