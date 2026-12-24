"""Whether a machine that connects out through the tunnel gateway can be
reached now, and what a dial to it gets while it cannot, judged from its
tunnel's row without dialing it."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional

from harness.core.sandbox.providers._ssh_connect import not_connected_error
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.contracts import tunnel_health
from src.server.database.computer import get_computer_for_workspace
from src.server.database.ssh_tunnels import computer_tunnel, computer_tunnel_down
from src.server.services.ssh_computers import SSH_KIND


def _tunnel_id(kind: Any, provider_config: Any) -> str:
    """The tunnel a computer of *kind* with *provider_config* connects out
    through, or "": only an ssh computer's machine may."""
    if kind != SSH_KIND:
        return ""
    return (provider_config or {}).get("tunnel") or ""


def tunnel_of(computer: Mapping[str, Any]) -> str:
    """The id of the tunnel an ssh computer's machine connects out through, or ""."""
    return _tunnel_id(computer.get("kind"), computer.get("provider_config"))


async def _tunnel_down(
    computer_id: Any, kind: Any, provider_config: Any, *, conn=None
) -> bool:
    if not computer_id or not _tunnel_id(kind, provider_config):
        return False
    return await computer_tunnel_down(str(computer_id), conn=conn)


async def computer_unreachable(computer: Optional[Mapping[str, Any]], *, conn=None) -> bool:
    """Whether *computer* is a machine the user brings that connects out
    through a tunnel, and that tunnel is not up.

    A machine the server dials directly has no tunnel record and is never
    judged unreachable here, nor is a cloud computer. A tunnel row that is
    gone is one the machine cannot connect through. Judged in Postgres by the
    predicate every worker's statements use (``computer_tunnel_down``), where
    the gateway records each tunnel's liveness, so every worker agrees; a
    computer that predicate could never find down costs no query.
    """
    if not computer or computer.get("status") == "deleted":
        return False
    return await _tunnel_down(
        computer.get("computer_id"),
        computer.get("kind"),
        computer.get("provider_config"),
        conn=conn,
    )


def not_connected_for(
    row: Optional[Mapping[str, Any]],
    *,
    name: Optional[str] = None,
    computer_id: Optional[str] = None,
) -> SSHConnectError:
    """What a dial gets for a machine whose tunnel, *row* as ``ssh_tunnels``
    selects it (None when gone), is not up: worded for why where its helper
    said, or it has been silent a while. ``name`` as ``not_connected_error``
    takes it."""
    away = tunnel_health.away(row, datetime.now(timezone.utc))
    return not_connected_error(name, computer_id=computer_id, away=away)


async def tunnel_not_connected(
    computer_id: str, tunnel_id: str, *, name: Optional[str] = None
) -> Optional[SSHConnectError]:
    """What a dial to the computer *computer_id* on the tunnel *tunnel_id*
    gets while that tunnel is down (``computer_tunnel_down``), known without
    the dial; None when it is not down. One read of the tunnel's row."""
    down, row = await computer_tunnel(str(computer_id), tunnel_id)
    if not down:
        return None
    return not_connected_for(row, name=name, computer_id=str(computer_id))


async def refuse_if_tunnel_down(
    computer_id: Optional[str], kind: Optional[str], provider_config: Any
) -> None:
    """Raise what a dial through the gateway would for a machine whose tunnel
    is down, known without the dial, naming the computer for its
    ``computer_unreachable`` frame. One Postgres read, and none for a
    computer without a tunnel.
    """
    tunnel_id = _tunnel_id(kind, provider_config)
    if not computer_id or not tunnel_id:
        return
    error = await tunnel_not_connected(str(computer_id), tunnel_id)
    if error is not None:
        raise error


async def computer_away(workspace_id: str, *, conn=None) -> Optional[Dict[str, Any]]:
    """The computer *workspace_id* runs on, while it cannot be reached; None
    when a turn there could reach it now.

    For work nobody is watching (an automation's firing, a wake, a
    report-back), which waits for the machine rather than fail at its
    connect. Home's work waits only where its turn would not run in the
    stand-in instead (``home_placement.home_turn_computer``). A read:
    nothing is started or placed.
    """
    from src.server.database.home_workspace import is_home_id

    computer = await get_computer_for_workspace(workspace_id, conn=conn)
    if not await computer_unreachable(computer, conn=conn):
        return None
    user_id = str(computer.get("user_id") or "")
    if is_home_id(user_id, workspace_id):
        from src.server.services.home_placement import home_turn_computer

        _, stand_in = await home_turn_computer(user_id, conn=conn)
        if stand_in:
            return None
    return dict(computer)
