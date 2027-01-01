"""What an ssh computer's owner may read back of its machine: the target,
the pinned host key's fingerprint, and its tunnel's state and health."""

from __future__ import annotations

import base64
import binascii
import functools
import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Literal, Mapping, Optional

from pydantic import ValidationError

from src.config.ssh_release import newer_helper, profiles_available
from src.server.contracts import tunnel_health
from src.server.database.ssh_key_line import KEY_LINE_NOTE
from src.server.database.ssh_runtime_note import RUNTIME_NOTE
from src.server.database.ssh_tunnels import gateway_settled, get_tunnels
from src.server.models.computer import ComputerSSHInfo
from src.server.models.computer_ssh import ComputerLimits, ComputerSSHHealth, ComputerSSHRuntimeNote
from src.server.services import computer_limits
from src.server.services.ssh_computers import SSH_KIND
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.ssh_tunnels import gateway_public_address

logger = logging.getLogger(__name__)


#: A tunnel row's ``state``, as ``ssh_tunnels`` selects it: not judged while
#: the gateway is not settled, since its dials then fail as its own outage.
TunnelState = Literal["live", "paired_elsewhere", "unsettled", "down"]


async def tunnels_for(
    user_id: str, computers: Iterable[Dict[str, Any]], *, conn=None
) -> Optional[Dict[str, Dict[str, Any]]]:
    """The tunnels *computers* name, by id, for :func:`ssh_info` to tell which are up.

    A tunnel no longer there is one the machine cannot connect through, and
    stands in as a row whose ``state`` is down, or unsettled while the
    gateway is. None when none of *computers* has a tunnel, so a listing
    without one costs no query, and when they cannot be read: whether a
    tunnel is up is not worth failing a listing over. Read on ``conn`` where
    a caller holding locks on it passes one, inside a savepoint, so a read
    that fails leaves the caller's transaction as it was.
    """
    tunnel_ids = {tunnel_of(computer) for computer in computers} - {""}
    if not tunnel_ids:
        return None
    try:
        if conn is None:
            return await _tunnels_with_gone(tunnel_ids)
        async with conn.transaction():
            return await _tunnels_with_gone(tunnel_ids, conn=conn)
    except Exception:  # noqa: BLE001 - shown as not known instead
        logger.warning("Could not read the tunnels of user %s", user_id, exc_info=True)
        return None


async def _tunnels_with_gone(
    tunnel_ids: set[str], *, conn=None
) -> Dict[str, Dict[str, Any]]:
    tunnels = await get_tunnels(tunnel_ids, conn=conn)
    gone = tunnel_ids - tunnels.keys()
    if gone:
        settled = await gateway_settled(conn=conn)
        state: TunnelState = "down" if settled else "unsettled"
        tunnels.update({tunnel_id: {"state": state} for tunnel_id in gone})
    return tunnels


def host_key_fingerprint(host_key: str) -> Optional[str]:
    """The SHA256 fingerprint OpenSSH shows for a key line; None if it does not decode.

    Worked out here rather than by the provider's key parser: a listing
    fingerprints every pinned key, each parsed when it was pinned.
    """
    parts = host_key.split()
    try:
        blob = base64.b64decode(parts[1], validate=True)
    except (IndexError, binascii.Error):
        return None
    digest = base64.b64encode(hashlib.sha256(blob).digest()).decode()
    return f"SHA256:{digest.rstrip('=')}"


@dataclass(frozen=True)
class TunnelView:
    """What an owner is shown of a machine's tunnel; as here, nothing known."""

    connected: Optional[bool] = None
    paired_elsewhere: bool = False
    health: Optional[ComputerSSHHealth] = None
    keep_awake: Optional[bool] = None
    limits: Optional[ComputerLimits] = None
    helper_outdated: bool = False
    helper_install: Optional[str] = None
    helper_auto_update: Optional[bool] = None
    helper_update_failed: bool = False


def _tunnel_view(tunnel_id: str, row: Mapping[str, Any], *, helper: bool) -> TunnelView:
    """The tunnel *row* (:func:`tunnels_for`'s) as its owner is shown it;
    ``helper`` says whether a helper paired the machine."""
    now = datetime.now(timezone.utc)
    reading = tunnel_health.read(row, now)
    health = None
    if reading is not None:
        try:
            health = ComputerSSHHealth.model_validate(reading, from_attributes=True)
        except ValidationError as e:
            # What this build stores always reads back, but a newer one, rolled
            # back past, may have stored a field this one types otherwise;
            # the list stays whole.
            logger.warning("Unreadable health on tunnel %s: %s", tunnel_id, e)
    state: TunnelState = row.get("state", "down")
    # A machine last seen connected shows so; one not seen is not known
    # while the gateway is not settled, as it is not down then.
    connected = None
    if state == "live" or row.get("live"):
        connected = True
    elif state != "unsettled":
        connected = False
    return TunnelView(
        connected=connected,
        paired_elsewhere=state == "paired_elsewhere",
        health=health,
        keep_awake=row.get("keep_awake"),
        limits=computer_limits.kept(row),
        helper_outdated=helper and tunnel_health.outdated(row, now),
        helper_install=row.get("helper_install"),
        # Only the standalone installer's is ours to update.
        helper_auto_update=(
            row.get("helper_auto_update", True)
            if row.get("helper_install") == "standalone"
            else None
        ),
        helper_update_failed=bool(row.get("helper_update_failed")),
    )


def _gateway_port() -> Optional[int]:
    """The port machines dial the gateway on, as the details show it; None
    when it is not configured or cannot be read, since a misset address only
    loses this row of the details, never the computer list."""
    try:
        gateway = gateway_public_address()
    except ValueError as e:
        _warn_unreadable_gateway(str(e))
        return None
    return gateway.port if gateway is not None else None


@functools.lru_cache(maxsize=8)
def _warn_unreadable_gateway(error: str) -> None:
    """Once per process for each unreadable address, not once per listing."""
    logger.warning("Gateway address unreadable, so no port is shown: %s", error)


def _runtime_note(note: Any, computer: Dict[str, Any]) -> Optional[ComputerSSHRuntimeNote]:
    if not note:
        return None
    try:
        return ComputerSSHRuntimeNote.model_validate(note)
    except ValidationError as e:
        # As for a health reading: a newer build may have stored another shape.
        logger.warning(
            "Unreadable runtime note on computer %s: %s", computer.get("computer_id"), e
        )
        return None


def ssh_info(
    computer: Dict[str, Any], tunnels: Optional[Dict[str, Dict[str, Any]]] = None
) -> Optional[ComputerSSHInfo]:
    """The part of an ssh computer's target its owner may read back.

    Never the rest of ``provider_config``: the key owner, and whatever a later
    field holds, stay on the server. ``tunnels`` is :func:`tunnels_for`'s
    answer; without it, whether the machine's tunnel is up is not known.
    """
    if computer.get("kind") != SSH_KIND:
        return None
    config = computer.get("provider_config") or {}
    host_key = config.get("host_key") or ""
    fingerprint = host_key_fingerprint(host_key) if host_key else None
    if host_key and fingerprint is None:
        # A listing never fails on one bad pin.
        logger.warning(
            "Could not fingerprint the host key of computer %s",
            computer.get("computer_id"),
        )
    shown = computer.get("config") or {}
    machine = shown.get("machine") if isinstance(shown.get("machine"), dict) else {}
    tunnel_id = tunnel_of(computer)
    tunnel = TunnelView()
    if tunnel_id and tunnels is not None:
        tunnel = _tunnel_view(
            tunnel_id, tunnels.get(tunnel_id) or {}, helper=bool(config.get("helper"))
        )
    return ComputerSSHInfo(
        runtime_profile=(
            config.get("runtime_profile", "full")
            if profiles_available(config.get("os") or "", machine.get("arch") or "")
            else None
        ),
        runtime_upgrade=(shown.get("runtime_upgrade") or {}).get("phase"),
        runtime_options=config.get("runtime_options", []),
        reuse_dependencies=bool(config.get("reuse_dependencies")),
        host=config.get("host") or "",
        port=int(config.get("port") or 22),
        username=config.get("username") or "",
        fingerprint=fingerprint,
        tunnel=bool(tunnel_id),
        tunnel_connected=tunnel.connected,
        gateway_port=_gateway_port() if tunnel_id else None,
        paired_elsewhere=tunnel.paired_elsewhere,
        health=tunnel.health,
        keep_awake=tunnel.keep_awake,
        helper_outdated=tunnel.helper_outdated,
        helper_install=tunnel.helper_install,
        helper_auto_update=tunnel.helper_auto_update,
        helper_update_failed=tunnel.helper_update_failed,
        helper_newer=(
            newer_helper(
                machine.get("arch") or "",
                tunnel.health.helper_version if tunnel.health else None,
            )
            if tunnel.helper_install
            else None
        ),
        helper=bool(config.get("helper")),
        os=config.get("os") or None,
        model=shown.get("model") or None,
        key_line_note=shown.get(KEY_LINE_NOTE) or None,
        runtime_note=_runtime_note(shown.get(RUNTIME_NOTE), computer),
        limits=tunnel.limits if computer_limits.available(computer) else None,
        **{k: machine.get(k) for k in ("distro", "arch", "cpu", "cores", "memory_bytes")},
    )
