"""Why a machine's login to the gateway ended, and the ``tunnel-events`` file
that keeps each tunnel's comings and goings.

The gateway's own reasons are recorded on the login when it chooses the
close: asyncssh closes a connection's forward before it reports the
connection lost, and its close of a connection the gateway ended reads like
the machine's own clean disconnect. A machine that said why it was going
ends with what it announced (``tunnel_health.announced``).
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

import asyncssh

from src.observability.event_log import write_event


class Ending(StrEnum):
    SILENCE = "silence_timeout"  # keepalives went unanswered
    MACHINE_CLOSED = "closed_by_machine"  # a clean SSH disconnect
    DROPPED = "dropped"  # the connection failed, as a reset or a dead peer
    SUPERSEDED = "superseded"  # its machine paired again since it came up
    EVICTED = "evicted"  # its tunnel passed the gateway's cap on logins
    REMOVED = "removed"  # its tunnel's row was deleted
    NO_FORWARD = "no_forward"  # no forward up in time after its login
    UNANSWERED_OPENS = "unanswered_opens"  # channel opens left unanswered
    GATEWAY_STOPPING = "gateway_stopping"


# The endings that are a machine's network losing it: it neither said it was
# going nor was let go.
LOST = frozenset({Ending.SILENCE, Ending.DROPPED, Ending.UNANSWERED_OPENS})

# An error's text kept with a dropped login's cause is cut to this.
_ERROR_MAX = 200


def loss_cause(exc: Exception | None) -> tuple[Ending, str | None]:
    """Why a connection the gateway did not close ended, from asyncssh's
    report of it: no error is the machine's clean disconnect."""
    if exc is None:
        return Ending.MACHINE_CLOSED, None
    if isinstance(exc, asyncssh.ConnectionLost) and "keepalive" in str(exc):
        return Ending.SILENCE, None
    return Ending.DROPPED, (str(exc) or type(exc).__name__)[:_ERROR_MAX]


@dataclass
class LoginEnding:
    """Why one machine's login ended, kept with the login.

    Each cause is recorded as it becomes known and :meth:`cause` weighs them
    once: the gateway's reason when it chose the close, else what the machine
    announced, else its newer pairing, else how asyncssh reported the loss.
    """

    # Why the gateway closed it; the first reason given stands.
    closed_for: Ending | None = None
    # Why its machine said it was going (``tunnel_health.announced``).
    announced: str | None = None
    # Its machine paired again since it came up.
    superseded: bool = False
    # How the connection ended, as asyncssh reported it (``loss_cause``).
    lost: tuple[Ending, str | None] | None = None

    def close_for(self, cause: Ending) -> None:
        if self.closed_for is None:
            self.closed_for = cause

    def announce(self, reason: str | None) -> None:
        """Keep why the machine said it is going; a farewell this server
        does not know (None) leaves an earlier one standing."""
        if reason is not None:
            self.announced = reason

    def lose(self, exc: Exception | None) -> None:
        """Keep asyncssh's report of how the connection ended; a later
        report replaces an earlier one, being the final word on it."""
        self.lost = loss_cause(exc)

    def cause(self) -> tuple[str | None, str | None]:
        """Why the login ended, and a dropped one's error; None while the
        gateway has not closed it and its loss is not reported."""
        if self.closed_for is not None:
            return self.closed_for, None
        if self.lost is None:
            return None, None
        if self.announced is not None:
            return self.announced, None
        if self.superseded:
            return Ending.SUPERSEDED, None
        return self.lost


def tunnel_event(change: str, tunnel_id: str | None = None, **fields: str | None) -> None:
    """How long each machine stays reachable, kept in the ``tunnel-events``
    file (``observability/event_log.py``) rather than beside the tunnel's own
    row, which holds only its latest state.

    A machine is reachable from ``connected`` until ``disconnected`` (written
    once its last connection closes) or ``superseded``; a gateway's start or
    stop ends every connection the gateway held. A ``disconnected`` carries
    the ``cause`` its last connection ended for, and a dropped one's
    ``error``.
    """
    write_event("tunnel-events", change, tunnel_id=tunnel_id, **fields)
