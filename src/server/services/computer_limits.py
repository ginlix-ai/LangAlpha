"""How much of a machine of the user's own its agent may use.

A Linux machine under remote control runs all of the agent's work inside the
helper's own systemd service, so a limit on that service holds for everything
the agent starts there and for nothing else on the machine. It is a drop-in
beside the service: systemd takes it at a reload, on the running service, and
keeps it across restarts. A Mac has no such limit to set.

The service is the tunnel's, and every computer on the machine shares it, so
the choice is kept on the tunnel's row. The machine is given it when its owner
changes it and on each connection (:func:`settle_due`), since a helper
installed anew starts without it, or with one an earlier pairing left. Both
run under the tunnel's lock and read the row there, so the last choice is what
the machine ends with.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from src.server.contracts.computer_errors import ComputerBusyError
from src.server.database import ssh_tunnel_limits as db
from src.server.database.session_lock import try_own_session_lock
from src.server.models.computer_ssh import ComputerLimits
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

__all__ = ["LimitsRefused", "available", "change", "kept", "settle_due"]

_TIMEOUT_S = 30
# How long a change waits for another on the same machine to end.
_LOCK_WAIT_S = 10.0
# A machine that did not answer is asked again this much later, or as it
# connects anew.
_RETRY_S = 60
# Each holds a database session of its own while the machine answers.
_SETTLING_AT_ONCE = 10
_settling: set[asyncio.Task[None]] = set()

# OOMPolicy: systemd otherwise ends the whole service, the connection with it,
# when the kernel stops one process of it for going over. No swap past the
# limit, or work over it grinds the machine's disk instead of ending.
#
# It answers what is in force, read from the kernel: systemd takes a CPUQuota
# without a word where the account was given no cpu controller to set it with.
_SCRIPT = r"""
memory=%(memory)s cores=%(cores)s
unit=$(sed -n 's|^0::.*/||p' /proc/self/cgroup 2>/dev/null)
case "$unit" in langalpha-helper*.service) ;; *) echo refused=service; exit 0 ;; esac
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
file="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/$unit.d/50-langalpha.conf"
want=
[ "$memory$cores" = 00 ] || want=$(
  echo '[Service]'; echo OOMPolicy=continue
  [ "$memory" = 0 ] || printf 'MemoryMax=%%sG\nMemorySwapMax=0\n' "$memory"
  [ "$cores" = 0 ] || echo "CPUQuota=${cores}00%%")
if [ "$want" != "$(cat "$file" 2>/dev/null)" ]; then
  if [ -z "$want" ]; then rm -f "$file"; else
    mkdir -p "${file%%/*}" && printf '%%s\n' "$want" >"$file.new" && mv -f "$file.new" "$file" ||
      { echo refused=write; exit 0; }
  fi
  systemctl --user daemon-reload || { echo refused=systemd; exit 0; }
fi
at="/sys/fs/cgroup$(sed -n 's|^0::||p' /proc/self/cgroup)"
echo "memory=$(cat "$at/memory.max" 2>/dev/null)"
echo "cpu=$(cat "$at/cpu.max" 2>/dev/null)"
"""


class LimitsRefused(Exception):
    """The machine did not take the limits, and was given back the ones it had."""


def available(computer: Mapping[str, Any]) -> bool:
    """Whether *computer* is a Linux machine its helper runs on as a service."""
    config = computer.get("provider_config") or {}
    return (
        computer.get("kind") == "ssh"
        and bool(config.get("helper"))
        and bool(tunnel_of(computer))
        and str(config.get("os") or "").lower() == "linux"
    )


def kept(tunnel: Mapping[str, Any]) -> ComputerLimits:
    """The limits its owner chose for a tunnel's machine; None is no limit."""
    limits = tunnel.get("limits") or {}
    # By name: a newer build, rolled back past, may have kept another.
    return ComputerLimits(memory_gb=limits.get("memory_gb"), cores=limits.get("cores"))


def _in_force(answer: str, limits: ComputerLimits) -> bool:
    said = dict(line.split("=", 1) for line in answer.splitlines() if "=" in line)
    if "refused" in said:
        return False
    memory = "max" if limits.memory_gb is None else str(limits.memory_gb * 1024**3)
    quota, _, period = said.get("cpu", "").partition(" ")
    if limits.cores is None:
        # No file at all where the account has no cpu controller.
        return said.get("memory") == memory and quota in ("", "max")
    return (
        said.get("memory") == memory
        and quota.isdigit()
        and period.isdigit()
        and int(quota) == limits.cores * int(period)
    )


async def _put(runtime: Any, limits: ComputerLimits) -> bool:
    """Whether the machine took them. Raises where it gave no answer. Run on
    the machine itself, as its service is every computer's on it, whether or
    not the one named here is started."""
    script = _SCRIPT % {"memory": limits.memory_gb or 0, "cores": limits.cores or 0}
    return _in_force(await runtime.run_on_machine(script, timeout=_TIMEOUT_S), limits)


@asynccontextmanager
async def _machine_of(computer: Mapping[str, Any]) -> AsyncIterator[Any]:
    from src.server.services.computer_manager import ComputerManager

    manager = ComputerManager.get_instance()
    async with manager._detached_runtime(
        str(computer["provider_ref"]), binding=manager._binding_from_computer("", dict(computer))
    ) as runtime:
        yield runtime


def _lock_key(tunnel_id: str) -> str:
    return f"tunnel-limits:{tunnel_id}"


async def change(computer: Mapping[str, Any], changes: Mapping[str, Any]) -> ComputerLimits | None:
    """Change the limits *changes* names, on the machine and then on its
    tunnel; the limits it then has. None where the tunnel is gone."""
    tunnel_id = tunnel_of(computer)
    async with try_own_session_lock(_lock_key(tunnel_id), wait_s=_LOCK_WAIT_S) as conn:
        if conn is None:
            raise ComputerBusyError("This machine's limits are being changed. Try again.")
        tunnel = await db.get_limits(tunnel_id, conn=conn)
        if tunnel is None:
            return None
        had = kept(tunnel)
        limits = had.model_copy(update=dict(changes))
        async with _machine_of(computer) as machine:
            await db.unsettle(tunnel_id, conn=conn)
            if not await _put(machine, limits):
                await _put(machine, had)
                raise LimitsRefused
        saved = await db.settle(
            tunnel_id, tunnel["connected_at"], limits.model_dump(), conn=conn
        )
    return limits if saved else None


async def _settle(computer: Mapping[str, Any]) -> None:
    """Give a machine that connected the limits it is to have, none included."""
    from src.server.services.machine_facts import read_machine_facts

    tunnel_id = tunnel_of(computer)
    try:
        async with _machine_of(computer) as machine:
            async with try_own_session_lock(_lock_key(tunnel_id)) as conn:
                tunnel = await db.get_limits(tunnel_id, conn=conn) if conn else None
                if tunnel is None or tunnel["limits_settled_for"] == tunnel["connected_at"]:
                    return
                limits = kept(tunnel)
                if not await _put(machine, limits):
                    logger.warning("[limits] tunnel %s's machine did not take %s", tunnel_id, limits)
                await db.settle(tunnel_id, tunnel["connected_at"], conn=conn)
            # Another size can be why it connected anew: Windows lends a PC's
            # Linux a share of its memory.
            await read_machine_facts(str(computer["computer_id"]), machine)
    except Exception as e:  # noqa: BLE001 - a later pass asks it again
        logger.info("[limits] tunnel %s not settled yet: %s", tunnel_id, type(e).__name__)


async def settle_due() -> None:
    """Start giving each machine that connected since it last was its limits.
    Beside the caller, a pass that one slow machine must not hold up."""
    free = _SETTLING_AT_ONCE - len(_settling)
    if free <= 0:
        return
    for computer in await db.unsettled_machines(free):
        connection = f"{tunnel_of(computer)}:{computer['tunnel_connected_at'].timestamp()}"
        if await throttle(f"tunnel-limits:{connection}", 1, _RETRY_S):
            task = asyncio.create_task(_settle(computer))
            _settling.add(task)
            task.add_done_callback(_settling.discard)
