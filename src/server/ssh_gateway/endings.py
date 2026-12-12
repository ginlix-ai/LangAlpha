"""Why a machine's login to the gateway ended, and the ``tunnel-events`` file
that keeps each tunnel's comings and goings.

The gateway's own reasons are recorded on the login when it chooses the
close: asyncssh closes a connection's forward before it reports the
connection lost, and its close of a connection the gateway ended reads like
the machine's own clean disconnect. A machine that said why it was going
ends with what it announced (``tunnel_health.announced``).
"""

from __future__ import annotations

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
