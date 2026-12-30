"""Keeps a Linux machine's own helper at the release this deployment serves.

A helper from the standalone installer has no package manager or app to
update it, so a sweep does: it logs in as any use of the computer would, puts
the release's archive on the machine and starts
``ssh_pairing/scripts/linux_helper_update.sh`` there, which switches over and
goes back if the new helper does not connect. That needs nothing of the helper,
so it reaches every one already out there. A packaged helper is APT's to
update; the sweep only notes that it is one, for what its owner is told.

A machine is looked at only while it is quiet, and asked about again once the
archive is there. The script then restarts the helper at once, or not at all
while a command runs: a restart left waiting for its moment could cut into work
begun since. A turn begun in those few seconds reconnects.
"""

from __future__ import annotations

import asyncio
import logging
import re
import shlex
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from importlib.resources import files
from typing import Any, Literal, Mapping, Optional

from src.config.ssh_release import Artifact, helper_release
from src.server.database import helper_updates as db
from src.server.services.ssh_pairing import linux_helper
from src.server.services.ssh_tunnels import deployment_tunnel_name
from src.server.services.sweep_loop import JitteredSweeper

logger = logging.getLogger(__name__)

Install = Literal["standalone", "package"]

SWEEP_INTERVAL_S = 600.0
SWEEP_BATCH_LIMIT = 25
QUIET = timedelta(minutes=10)
# How long a look may take, a slow download included, before another worker
# may take the machine.
_HOLD = timedelta(minutes=30)
# A look is one short command, and a new release waits for the next one.
_CURRENT_AGAIN = timedelta(hours=6)
# Past the ten minutes the new helper has to connect, when the look says how
# it went.
_STARTED_AGAIN = timedelta(minutes=15)
_BUSY_AGAIN = timedelta(minutes=10)
_ERROR_AGAIN = timedelta(hours=1)
# How long a release that did not work on the machine is not tried again there.
# It may have been the network.
_FAILED_FOR = timedelta(days=1)
_LOOK_TIMEOUT_S = 30
# How long the machine found idle may still be taken for idle by the script.
_IDLE_HOLDS_S = 30
_STAGE_TIMEOUT_S = 300


@dataclass(frozen=True)
class Found:
    """How the machine's helper was installed, and the release it runs."""

    arch: str
    install: Optional[Install] = None
    digest: str = ""
    failed: str = ""


def look_script(deployment: str) -> str:
    return f"""r="$HOME"/.langalpha/helpers/{shlex.quote(deployment)}
echo "arch=$(uname -m)"
if [ -e "$r/package-id" ]; then echo install=package
elif [ -L "$r/current" ]; then echo install=standalone
echo "digest=$(readlink "$r/current")"
echo "failed=$(find "$r/update-failed" -mmin -{int(_FAILED_FOR.total_seconds() // 60)} -exec cat {{}} + 2>/dev/null)"
fi
"""


def read_look(stdout: str) -> Found:
    """Taken as the owner's machine says, which may be anything."""
    facts = dict(line.split("=", 1) for line in stdout[:4096].splitlines() if "=" in line)
    install, digest = facts.get("install"), facts.get("digest", "")
    if install == "standalone" and not re.fullmatch("[0-9a-f]{64}", digest):
        install = None
    return Found(
        arch=facts.get("arch", ""),
        install=install if install in ("standalone", "package") else None,
        digest=digest,
        failed=facts.get("failed", "").strip(),
    )


def start_script(deployment: str, old: str, digest: str, *, until: int) -> str:
    """Starts the update apart from this login, which it will end, in a unit
    that runs again if it is killed or the machine restarts first. It may
    restart the helper before *until*, by the machine's clock. A second one
    while the first still runs is not started."""
    updater = (files(linux_helper.__package__) / "scripts/linux_helper_update.sh").read_text()
    helper = f"langalpha-helper-{deployment}"
    unit = f"{helper}-update.service"
    return f"""set -eu
export XDG_RUNTIME_DIR="${{XDG_RUNTIME_DIR:-/run/user/$(id -u)}}"
root="$HOME"/.langalpha/helpers/{shlex.quote(deployment)}
units="${{XDG_CONFIG_HOME:-$HOME/.config}}/systemd/user"
case "$(systemctl --user is-active {unit} || :)" in
  active|activating|deactivating) echo waiting; exit 0 ;;
esac
cat > "$root/update.sh.new" <<'UPDATE'
{updater}
UPDATE
mv -Tf "$root/update.sh.new" "$root/update.sh"
cat > "$units/{unit}" <<'UNIT'
[Unit]
Description=Linux SSH helper update ({deployment})
After={helper}.service
[Service]
Type=exec
Restart=on-abnormal
ExecStart=/bin/sh "%h/.langalpha/helpers/{deployment}/update.sh" {deployment} {old} {digest} {until}
[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload
systemctl --user enable --quiet {unit}
systemctl --user start {unit}
echo started
"""


async def converge(
    runtime: Any, tunnel_id: str, *, auto_update: bool, may_start: Callable[[], Awaitable[bool]]
) -> None:
    """Look at one machine, and start its helper's update when it runs
    another release than this deployment's. ``may_start`` is asked last: the
    owner or a turn may have come along while the archive was sent."""
    deployment = await deployment_tunnel_name()
    found = read_look(await runtime.run_on_machine(look_script(deployment), timeout=_LOOK_TIMEOUT_S))
    want: Optional[Artifact] = helper_release(found.arch)
    if want is None or found.install != "standalone" or found.digest == want.digest:
        await db.settle(tunnel_id, again_in=_CURRENT_AGAIN, install=found.install, failed=False)
        return
    failed = found.failed == want.digest
    if failed:
        logger.warning(
            "The helper on tunnel %s stays on %s: %s did not work there",
            tunnel_id, found.digest[:12], found.failed[:12],
        )
    # Before the update, which may fail: the owner's switch shows from here on.
    await db.settle(tunnel_id, again_in=_CURRENT_AGAIN, install=found.install, failed=failed)
    if failed or not auto_update:
        return
    await runtime.stage_file(want, timeout=_STAGE_TIMEOUT_S)
    # Read before asking, so a slow connection uses the time up, not stretches it.
    clock = int(await runtime.run_on_machine("date +%s", timeout=_LOOK_TIMEOUT_S))
    if not await may_start():
        await db.postpone(tunnel_id, _BUSY_AGAIN)
        return
    said = await runtime.run_on_machine(
        start_script(deployment, found.digest, want.digest, until=clock + _IDLE_HOLDS_S),
        timeout=_LOOK_TIMEOUT_S,
    )
    logger.info(
        "Helper update on tunnel %s: %s, %s to %s",
        tunnel_id, said.strip()[:100], found.digest[:12], want.digest[:12],
    )
    await db.postpone(tunnel_id, _STARTED_AGAIN)


class HelperUpdateSweeper(JitteredSweeper):
    name = "HelperUpdateSweeper"
    interval = SWEEP_INTERVAL_S

    async def sweep_once(self) -> None:
        # Read each pass: a release may be put in place while this runs.
        if not await asyncio.to_thread(linux_helper.available):
            return
        # One at a time, so a slow download holds up no other machine's claim.
        for _ in range(SWEEP_BATCH_LIMIT):
            if self._stop_event.is_set():
                return
            row = await db.claim_due(quiet=QUIET, hold=_HOLD)
            if row is None:
                return
            await self._look(row)

    async def _look(self, row: Mapping[str, Any]) -> None:
        from src.server.database.computer import get_computer
        from src.server.services.computer_manager import ComputerManager

        tunnel_id = row["tunnel_id"]
        manager = ComputerManager.get_instance()

        async def idle() -> bool:
            for computer_id in row["computer_ids"]:
                if await manager._machine_has_active_tasks(computer_id):
                    return False
            return True

        async def may_start() -> bool:
            return await idle() and await db.may_update(tunnel_id, quiet=QUIET)

        try:
            if not await idle():
                await db.postpone(tunnel_id, _BUSY_AGAIN)
                return
            computer = await get_computer(row["computer_ids"][0])
            # Reconnected since it was claimed, it may be on another machine.
            if computer is None or computer["provider_config"].get("tunnel") != tunnel_id:
                return
            async with manager._detached_runtime(
                str(computer["provider_ref"]), binding=manager._binding_from_computer("", computer)
            ) as runtime:
                await converge(
                    runtime,
                    tunnel_id,
                    auto_update=row["helper_auto_update"],
                    may_start=may_start,
                )
        except Exception as exc:  # noqa: BLE001 - one machine never ends the pass
            logger.warning(
                "[%s] could not look at tunnel %s (%s: %s); again in %d min",
                self.name, tunnel_id, type(exc).__name__, str(exc)[:300],
                _ERROR_AGAIN.total_seconds() // 60,
            )
            await db.postpone(tunnel_id, _ERROR_AGAIN)
