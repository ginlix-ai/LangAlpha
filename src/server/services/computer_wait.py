"""A turn whose computer is away: how long it is tried again, and how it
waits once that is over.

Most machines that drop are back within a minute, so the turn first tries
again with growing gaps (:data:`RETRY_GAPS_S`) while its reader is told it is
reconnecting. Past that nothing runs: the turn settles as a stop its computer
caused (``COMPUTER_LOST_REASON``) and its ``restart_resume`` job is parked on
the machine, which makes it due again by connecting
(``notification_parking.release_for_reachable_computers``). So a wait costs
no process, and outlives the app that sent the message and this server.

A machine the server dials itself never tells it is back, and neither does a
gateway that is down, so a turn that found either tries again by the clock,
less and less often (:func:`next_try_in`).
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional

from fastapi import HTTPException

from harness.core.sandbox.providers.ssh_errors import (
    SSHConnectError,
    TunnelAwayReason,
    connect_failure,
    unreachable_computer_id,
)
from src.llms.claude_code import computer_lost
from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    COMPUTER_WAIT_META,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
    RESUMED_LOST_META,
    WAITED_META,
    computer_wait_of,
    is_computer_lost_stop,
    is_restart_interrupted,
    waited_for_computer,
    waiting_since,
    waits_for_computer,
)
from src.server.models.additional_context import sent_context
from src.server.services.runs.pending_input import read_pending_input

#: How long a turn tries its computer again before it parks.
RETRY_FOR_S = 60.0
#: The gaps between those tries; the last one repeats.
RETRY_GAPS_S = (1.0, 2.0, 4.0, 8.0, 10.0)

#: What a machine said before it went that no minute brings back.
_GONE_FOR_LONGER = frozenset(
    {TunnelAwayReason.ASLEEP, TunnelAwayReason.SHUT_DOWN, TunnelAwayReason.SILENT}
)
#: What a machine says of itself that only its owner can put right.
_NEEDS_ITS_OWNER = frozenset({TunnelAwayReason.REMOVED, TunnelAwayReason.BLOCKED})

# The first gap between a parked turn's tries of a machine that does not tell
# when it is back, doubled at each up to the longest.
_CLOCK_FIRST_S = 60
_CLOCK_LONGEST_S = 15 * 60

#: A wait this long is told to the agent: what the message calls now, or
#: today, may have passed.
TOLD_AFTER = timedelta(minutes=10)
#: One this long has its orders put to the user: short of the ten minutes by
#: what the turn may yet spend trying its computer, which is settled as it
#: starts.
ASKS_AFTER = TOLD_AFTER - timedelta(seconds=RETRY_FOR_S)
#: One this long is told to the user under the message.
SHOWN_AFTER = timedelta(minutes=2)


def waitable(exc: BaseException) -> Optional[SSHConnectError]:
    """The connect failure behind ``exc`` when the machine may come back by
    itself, else None: one that answered and refused, was removed, was paired
    elsewhere or that its network keeps from the gateway needs its owner, and
    a cloud computer's failure is not a machine that is away."""
    failure = connect_failure(exc)
    if failure is None or failure.answered:
        return None
    if failure.away is not None and failure.away.reason in _NEEDS_ITS_OWNER:
        return None
    return failure


def retry_gaps(failure: SSHConnectError, *, by_clock: bool = False) -> Iterator[float]:
    """The gaps to try the machine again at, none for one that said it is
    going away for longer, nor for a parked turn's own try (``by_clock``) of
    a machine that does not tell when it is back, which the next one follows.
    The time the tries themselves take counts, since a machine that says
    nothing holds each one to its timeout."""
    if failure.away is not None and failure.away.reason in _GONE_FOR_LONGER:
        return
    if by_clock and not _tells_it_is_back(failure.code):
        return
    began, slept = time.monotonic(), 0.0
    for i in range(1000):
        left = RETRY_FOR_S - max(slept, time.monotonic() - began)
        gap = min(RETRY_GAPS_S[min(i, len(RETRY_GAPS_S) - 1)], left)
        if gap <= 0:
            return
        slept += gap
        yield gap


@dataclass
class ComputerWait:
    """One turn's wait for its computer. ``failure`` is set while the turn
    has none: what ends the turn then (its reader closing the app included)
    parks it rather than failing it, where ``parks``."""

    #: Whether the turn may park. One whose input only its client can send
    #: again, one an automation runs, which parks its own firing, and one a
    #: chat app sent, which reads a stopped run as its answer, may not.
    parks: bool
    since: datetime
    tries: int = 0
    failure: Optional[SSHConnectError] = None
    #: The computer it waits for, which not every failure names.
    computer_id: Optional[str] = None
    #: The user chose an answer without the computer: found away, the turn
    #: runs on a session every call of which fails at once.
    without_computer: bool = False
    #: Whether it does.
    offline: bool = False
    #: The computer the turn waited for before this try of it, which its
    #: workspace may have left since.
    awaited: Optional[str] = None
    #: The waiting run the turn goes on from, and the one it leaves behind:
    #: an edit of the message that waits sends another in its place.
    goes_on_from: Optional[str] = None
    leaves: Optional[str] = None
    #: How long what the turn is asked had waited before it started, on this
    #: computer or behind another message that did.
    waited: timedelta = timedelta(0)
    #: The turn sends a message again that never reached the agent, or goes on
    #: from work its computer dropped under.
    sends_again: bool = False
    resumes_work: bool = False

    @classmethod
    def begin(
        cls,
        *,
        parks: bool,
        continues: Optional[Mapping[str, Any]],
        latest: Optional[Mapping[str, Any]] = None,
        waited: timedelta = timedelta(0),
        resumes: Optional[str] = None,
        without_computer: bool = False,
    ) -> "ComputerWait":
        """A turn's wait, going on from that of the stopped run it
        ``continues``, so its deadline is counted from the first. One that
        sends again a message whose wait ran out starts a wait of its own.
        ``latest`` is the thread's newest run, which the turn leaves behind if
        it still waits. ``waited`` is how long the oldest thing it brings has
        waited, beside what it ``continues``. ``resumes`` is the waiting run the
        server's own turn was posted for, whatever that run reads as by now."""
        meta = (continues.get("metadata") or {}) if continues else {}
        wait = cls(
            parks=parks,
            since=datetime.now(timezone.utc),
            without_computer=without_computer,
            goes_on_from=resumes,
            waited=max(waited, waited_for_computer(continues)),
            resumes_work=bool(meta.get(RESUMED_LOST_META)),
        )
        if is_restart_interrupted(continues) and is_computer_lost_stop(continues):
            assert continues is not None
            if resumes is None and waits_for_computer(continues):
                wait.goes_on_from = _run_id(continues)
            wait.since = waiting_since(continues) or wait.since
            wait.tries = int(computer_wait_of(continues).get("tries") or 0)
            wait.awaited = computer_wait_of(continues).get("computer_id")
            wait.sends_again = read_pending_input(continues) is not None
            wait.resumes_work = wait.resumes_work or not wait.sends_again
        if waits_for_computer(latest) and _run_id(latest) != wait.goes_on_from:
            wait.leaves = _run_id(latest)
        return wait

    @property
    def asks_orders(self) -> bool:
        """Whether what is asked is old enough that the user is asked before
        each order. Every run that goes on from this one has waited as long
        (``WAITED_META``), so it asks too."""
        return self.waited >= ASKS_AFTER

    @property
    def parked(self) -> bool:
        """Whether an ending now parks the turn."""
        return self.parks and self.failure is not None

    def gaps(self, failure: SSHConnectError) -> Iterator[float]:
        """The gaps this try of the turn tries its machine again at."""
        return retry_gaps(failure, by_clock=self.goes_on_from is not None)

    def run_metadata(self) -> dict[str, Any]:
        """What a turn that goes on from a wait is stamped with at its START:
        the wait's record, and what the runs after it must know of it. Empty
        for any other."""
        return {
            **({COMPUTER_WAIT_META: self._record()} if self.tries else {}),
            **({WAITED_META: int(self.waited.total_seconds())} if self.waited else {}),
            **({RESUMED_LOST_META: True} if self.resumes_work else {}),
        }

    def in_start(
        self, run_id: str, then: Optional[Callable[[Any], Awaitable[None]]]
    ) -> Optional[Callable[[Any], Awaitable[None]]]:
        """What the START transaction also does for a turn with a wait before
        it. One that goes on from a waiting run takes that run over, unless a
        stop ended the wait first, and records how long it waited and for
        which computer on its query row, which its replay shows under the
        message; a turn starts as its machine is back, so that is the wait's
        length. One that leaves a waiting run behind ends that run's own
        resume."""
        if self.goes_on_from is None and self.leaves is None:
            return then

        async def run(conn: Any) -> None:
            from src.server.database.conversation.queries import set_run_query_metadata
            from src.server.database.runs import restart_resume as rr_db

            if self.leaves is not None:
                await rr_db.supersede_wait(conn, self.leaves)
            if self.goes_on_from is not None and not await rr_db.take_over_wait(
                conn, self.goes_on_from, by=run_id
            ):
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "not_retryable",
                        "message": "The message that waited for its computer "
                        "was just stopped. Send it again.",
                    },
                )
            if self.goes_on_from is not None:
                waited = int((datetime.now(timezone.utc) - self.since).total_seconds())
                if waited >= SHOWN_AFTER.total_seconds():
                    await set_run_query_metadata(
                        conn,
                        run_id,
                        COMPUTER_WAIT_META,
                        {"waited_s": waited, "computer_id": self.awaited},
                    )
            if then is not None:
                await then(conn)

        return run

    def stop_metadata(self) -> dict[str, Any]:
        """The marks of a turn that parks: a stop its computer caused, which
        its resume takes up."""
        self.tries += 1
        return {
            "cancelled_by_user": False,
            RESTART_INTERRUPTED_META: True,
            RESTART_REASON_META: COMPUTER_LOST_REASON,
            COMPUTER_WAIT_META: self._record(),
        }

    def _record(self) -> dict[str, Any]:
        record: dict[str, Any] = {"since": self.since.isoformat(), "tries": self.tries}
        if self.failure is not None:
            record["code"] = self.failure.code
            if self.computer_id:
                record["computer_id"] = self.computer_id
        return record


def _run_id(run: Optional[Mapping[str, Any]]) -> Optional[str]:
    return str(run["conversation_response_id"]) if run else None


def late_notice(waited: timedelta, what: str) -> str:
    """What the agent is told of ``what`` that waited so long."""
    return (
        f"The {what} waited {for_people(waited)} for the computer. Prices and "
        "news from before the wait are out of date: read them again before "
        "you rely on them. The user is asked before any order of this turn "
        "goes out, whatever their settings."
    )


def _tells_it_is_back(code: Optional[str]) -> bool:
    """Whether the return of a machine that failed with ``code`` is announced:
    a tunneled one's is, by its tunnel. A record with no code says nothing to
    wait out."""
    return code in (None, "not_connected")


def turn_lost_computer(exc: Optional[BaseException]) -> bool:
    """Whether ``exc`` stops its turn for a computer that went away, to be
    resumed once it is back: a tool call's (``resumes_with_computer``) or a
    Claude Code CLI's."""
    if computer_lost(exc) is not None:
        return True
    for _ in range(32):
        if exc is None:
            return False
        if getattr(exc, "resumes_with_computer", False):
            return True
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return False


def lost_computer_metadata(exc: BaseException) -> dict[str, Any]:
    """What a run its computer stopped is marked with beside the restart's
    mark; empty for a stop of any other cause. ``exc`` may be the connect
    failure alone, which a subagent's pause carries."""
    failure = connect_failure(exc)
    if failure is None and not turn_lost_computer(exc):
        return {}
    record: dict[str, Any] = {
        "since": datetime.now(timezone.utc).isoformat(),
        "tries": 1,
    }
    if failure is not None:
        record["code"] = failure.code
    if computer_id := unreachable_computer_id(exc):
        record["computer_id"] = computer_id
    return {RESTART_REASON_META: COMPUTER_LOST_REASON, COMPUTER_WAIT_META: record}


def next_try_in(run: Mapping[str, Any], now: datetime) -> int:
    """Seconds until a parked turn's machine is worth another try, 0 when it
    is now. Only for a failure whose end nothing announces: a tunneled machine
    that was away (``not_connected``) is known back by its tunnel."""
    wait = computer_wait_of(run)
    stopped = run.get("cancel_requested_at")
    if _tells_it_is_back(wait.get("code")) or stopped is None:
        return 0
    tries = max(int(wait.get("tries") or 1), 1)
    gap = min(_CLOCK_FIRST_S * 2 ** min(tries - 1, 10), _CLOCK_LONGEST_S)
    return max(int(gap - (now - stopped).total_seconds()), 0)


def sent_beside(request: Any) -> dict[str, Any]:
    """What ``request`` carries that its turn's query row does not keep, by
    the ``RetryRequest`` field that brings it again."""
    sent: dict[str, Any] = {}
    if context := sent_context(getattr(request, "additional_context", None)):
        sent["additional_context"] = [c.model_dump(mode="json", exclude_none=True) for c in context]
    if views := getattr(request, "chart_views", None):
        # Whole: a layout's view may have no window, and is unreadable without
        # the empty ``from`` and ``to`` that say so.
        sent["chart_views"] = [view.model_dump(mode="json") for view in views]
    for name in ("llm_model", "reasoning_effort", "speed"):
        if (value := getattr(request, name, None)) is not None:
            sent[name] = value
    if getattr(request, "keep_full_context", False):
        sent["keep_full_context"] = True
    return sent


def for_people(waited: timedelta) -> str:
    """A wait's length as the agent is told it."""
    minutes = max(int(waited.total_seconds() // 60), 1)
    hours, minutes = divmod(minutes, 60)
    parts = [f"{hours} h"] if hours else []
    if minutes:
        parts.append(f"{minutes} min")
    return " ".join(parts)
