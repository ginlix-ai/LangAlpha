"""Whether Windows keeps a PC's Linux environment running by itself, asked of
the PC through that environment, whose Windows programs run as the person.

``windows_fix.ps1`` there is the one that knows and the one that acts; this only
runs it. A PC that does not answer, as one connected by the Linux command, is
not known, never a failure.
"""

from __future__ import annotations

import logging
import shlex
from typing import Any

from src.server.services.ssh_tunnels import deployment_tunnel_name

logger = logging.getLogger(__name__)

_CHECK_S = 15
_START_S = 60


def is_windows(computer: dict) -> bool:
    machine = (computer.get("config") or {}).get("machine") or {}
    return (machine.get("distro") or "").startswith("Windows")


async def starts_with_windows(
    runtime: Any, *, turn_on: bool = False
) -> bool | None:
    """Whether it does, once turned on where *turn_on* asks for that; None
    where the PC did not say."""
    limit, switch = (_START_S, "-Start") if turn_on else (_CHECK_S, "-Check")
    try:
        ask = (
            "& (Join-Path $env:LOCALAPPDATA "
            f"langalpha-computers\\{await deployment_tunnel_name()}\\fix.ps1) {switch}"
        )
        # From a folder Windows has, as its programs fail in Linux's own. Named
        # by its root's path there, as a service is not told the environment's name.
        said = await runtime.run_on_machine(
            "cd /mnt/c && root=$(wslpath -w /) || exit 0\n"
            "root=${root%\\\\}\n"
            'export LANGALPHA_LINUX="${root##*\\\\}" WSLENV=LANGALPHA_LINUX\n'
            f"timeout -k 1 {limit} Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
            f" -NoProfile -ExecutionPolicy Bypass -Command {shlex.quote(ask)}"
            " </dev/null 2>/dev/null | tr -d '\\r'\n",
            timeout=limit + 7,
        )
    except Exception:  # noqa: BLE001 - not known, which fails no check
        logger.info("Could not ask a PC how it starts", exc_info=True)
        return None
    return {"start=on": True, "start=off": False}.get(said.strip())
