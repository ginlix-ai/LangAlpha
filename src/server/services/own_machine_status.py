"""A machine of the user's own: its computer's status is its connection's.

Running while the server can reach it, stopped while it is away. Its owner
never starts or stops it (the routes refuse with ``own_machine``), but may have
a start that failed there tried again (``may_try_again``); work on a stopped
one starts it, as work on a stopped cloud computer does. This module
holds the rule for which failures take such a machine down or hold it down,
and the writes every judge of its connection makes through it: the tunnel
reconciler (``ssh_tunnel_status``), a failed dial to a running one (the
manager's attach), and a repair that finds it errored.

Going away is a status write and nothing more: its tokens, its file mount and
any worker's session stay as they are. Coming back is a bare status write too
(the reconciler's, for a tunneled machine), after which an acquire attaches to
the running row rather than starting it, and an attach mints neither: tokens
are kept by an asset sync a cooldown skips, and whether the mount is owed is
each worker's memory, which a revoke on another worker does not reach. So a
revoke at each disconnect would leave a machine that reconnects without
either. A repair of a running machine is the one full stop (``_repair``),
since what it changes is what a start reads.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Mapping, Optional, Sequence

from fastapi import HTTPException
from psycopg import sql

from harness.core.sandbox.providers.ssh_errors import (
    UNANSWERED_CODES,
    SSHConnectError,
    connect_failure,
)
from src.server.database.computer import (
    get_computer,
    hold_stopped_computer_failure,
    update_computer_status,
)
from src.server.models.computer import ComputerStatus
from src.server.models.computer_cause import StopCause
from src.server.services.computer_start_failure import (
    INSTALL_FAILED,
    REPAIR_CODES,
    START_FAILED,
    describe_start_failure,
)
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.ssh_computers import SSH_KIND, is_own_computer
from src.server.services.ssh_tunnel_reach import tunnel_not_connected, tunnel_of

# The owner may not use the machine (a suspended account, or own machines
# the policy forbids), found while it was connected and stopped.
USE_REFUSED = "use_refused"

# The failed starts a machine's connection explains: it did not answer, or
# its tunnel or the gateway was down.
RETURNS_WITH_CONNECTION: frozenset[str] = frozenset(UNANSWERED_CODES)

# The failed starts a tunneled machine is started again for while its tunnel
# is live, each once its backoff has passed (``ssh_tunnels.tunnel_starts``):
# those its connection explains, a start that failed for a reason no
# check named, which a connection lost midway gives, and a Python install
# whose cause may pass. Any other (a refusal its
# owner repairs, a use the policy refused) would only fail again, and holds
# it stopped however it connects, until work starts it and tries again; a
# start that succeeds clears the failure, and with it the hold.
RETRIED_WHILE_CONNECTED: frozenset[str] = RETURNS_WITH_CONNECTION | {START_FAILED, INSTALL_FAILED}

# A dial to a machine that did not answer, as the row recorded it.
_UNANSWERED = frozenset({"unreachable", "timeout"})


def stopped_away(computer: Mapping[str, Any]) -> bool:
    """Whether a stopped computer of the user's own stopped because its
    machine went away, as its kept failure says, rather than for a repair."""
    code = (computer.get("start_failure") or {}).get("code")
    return code in RETURNS_WITH_CONNECTION


def may_try_again(computer: Mapping[str, Any]) -> bool:
    """Whether its last start reached the machine and failed there, on
    something its owner may have put right since: not one its connection
    explains, which its connection ends, nor one only a repair or the policy
    lets through."""
    code = (computer.get("start_failure") or {}).get("code")
    return bool(code) and code not in RETURNS_WITH_CONNECTION | REPAIR_CODES | {USE_REFUSED}


def away_failure(
    exc: BaseException, *, kind: Optional[str], tunneled: bool
) -> Optional[dict[str, Any]]:
    """The failure a running machine of the user's own is stopped with after
    a dial to it failed with *exc*, or None when the failure leaves it up.

    A refusal its owner repairs holds it stopped however it connects. A
    machine dialed directly that did not answer is away; a tunneled one that
    did not answer is left to its connection, which says so first. Any other
    failure (its SSH server off, the gateway down) is not the machine gone.
    """
    if kind != SSH_KIND:
        return None
    failure = connect_failure(exc)
    if failure is None:
        return None
    described = describe_start_failure(exc)
    if failure.answered:
        return described if described["code"] in REPAIR_CODES else None
    if tunneled or not failure.machine_silent:
        return None
    return described


def refusal_failure(exc: HTTPException) -> dict[str, Any]:
    """A refused use as the row keeps it, in the words the start's refusal
    gives the owner."""
    detail = exc.detail
    message = detail.get("message") if isinstance(detail, dict) else detail
    return {
        "code": USE_REFUSED,
        "message": str(message or "This machine cannot be used now."),
        "owner": None,
    }


def same_machine(
    root_dir: Optional[str],
    provider_config: Optional[Mapping[str, Any]],
    *,
    stopped_at: Optional[datetime],
) -> sql.Composable:
    """SQL true while the computer row aliased ``c`` is still the machine a
    caller dialed: the same folder and target, and the ``stopped_at`` it read
    before the dial. A repair stops a running machine before it changes it,
    even one that keeps both (taking its folder back), so a dial that failed
    before the repair says nothing of the machine after. The database's own
    value, so no clock is compared; ``updated_at`` would not do, as the
    attach stamps it itself before it dials."""
    return (
        sql.SQL("c.root_dir IS NOT DISTINCT FROM ")
        + sql.Literal(root_dir)
        + sql.SQL("::text AND COALESCE(c.provider_config, '{}'::jsonb) = ")
        + sql.Literal(json.dumps(dict(provider_config or {})))
        + sql.SQL("::jsonb AND c.stopped_at IS NOT DISTINCT FROM ")
        + sql.Literal(stopped_at)
        + sql.SQL("::timestamptz")
    )


async def mark_away(
    computer_id: str,
    *,
    expected: str | Sequence[str],
    failure: Optional[dict[str, Any]] = None,
    guard: Optional[sql.Composable] = None,
    cause: StopCause = "connection",
) -> Optional[dict[str, Any]]:
    """Stop the machine's computer from *expected*, with *failure* as why;
    None when the row moved first or *guard* no longer holds."""
    with computer_cause(cause, client=None):
        return await update_computer_status(
            computer_id,
            ComputerStatus.STOPPED,
            expected=expected,
            start_failure=failure,
            guard=guard,
        )


async def hold_refused(
    computer_id: str, exc: HTTPException, *, guard: Optional[sql.Composable] = None
) -> bool:
    """Keep the refused use on the stopped row, which holds it there until
    work asks again. Not on a running row: a start that won meanwhile asked
    the policy itself; nor where *guard* no longer holds."""
    return await hold_stopped_computer_failure(
        computer_id, refusal_failure(exc), guard=guard
    )


async def away_error(
    computer: Mapping[str, Any], *, name: Optional[str] = None
) -> Optional[Exception]:
    """What a dial to *computer*, the user's own machine with its computer
    stopped, would get now, known without the dial; None when one may reach
    it and so should be made.

    A tunnel judged down is the machine not connected. A failure that holds
    it stopped is what a dial gets again: a refusal its owner repairs, or a
    use the policy still refuses (asked again, so a lifted one is no longer
    an answer). A machine dialed directly whose last dial found no one did
    not answer when last reached. Anything else is None: a stopped machine
    not judged away.
    """
    from src.server.services.account import refuse_machine_use

    if not is_own_computer(computer) or not computer.get("computer_id"):
        return None
    computer_id = str(computer["computer_id"])
    tunnel_id = tunnel_of(dict(computer))
    tunneled = bool(tunnel_id)
    if tunneled and (down := await tunnel_not_connected(computer_id, tunnel_id, name=name)):
        return down
    row = await get_computer(computer_id)
    if row is None or row.get("status") != ComputerStatus.STOPPED:
        return None
    failure = row.get("start_failure") or {}
    code = failure.get("code")
    if code == USE_REFUSED:
        try:
            await refuse_machine_use(row.get("kind"), row.get("user_id"))
        except HTTPException as e:
            return e
        return None
    if code in REPAIR_CODES:
        return HTTPException(status_code=422, detail=str(failure.get("message") or code))
    # A machine dialed directly is away only by the dial that found it so;
    # one stopped with no such failure (before its status was its
    # connection's, or for a repair) was stopped, not lost.
    if tunneled or code not in _UNANSWERED:
        return None
    return SSHConnectError(
        code,
        f"{name or 'The machine'} did not answer when it was last reached.",
        computer_id=computer_id,
    )
