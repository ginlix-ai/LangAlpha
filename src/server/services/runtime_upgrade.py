"""Resume SSH package changes after lost connections and backend restarts."""

import asyncio
import logging
import time

from harness.core.sandbox.providers.ssh_errors import SSHConnectError, UNANSWERED_CODES
from harness.core.sandbox.runtime import SandboxTransientError
from src.server.contracts.computer_errors import ComputerRepairRefused
from src.server.database import runtime_upgrade as jobs
from src.server.database.computer import get_computer
from src.server.database.session_lock import try_own_session_lock
from src.server.services import account, computer_start
from src.server.services.background_starts import schedule_start
from src.server.services.sweep_loop import JitteredSweeper
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.runs.restart_drain import draining
from src.server.services.ssh_computer_repair import RepairWaitingForWork

logger = logging.getLogger(__name__)


# Bound the dedicated session-lock connections per worker, including new
# requests. The durable queue remains authoritative when a worker is full.
_slots = asyncio.Semaphore(4)


def schedule(cid: str) -> None:
    schedule_start(f"runtime-upgrade:{cid}", lambda: resume(cid))


class RuntimeUpgradeScanner(JitteredSweeper):
    name = "ssh-runtime-upgrades"
    interval = 10

    async def sweep_once(self) -> None:
        if draining():
            return
        for cid in await jobs.outstanding():
            schedule(cid)


async def resume(cid: str) -> None:
    from src.server.services.computer_manager import ComputerManager

    async with _slots, try_own_session_lock(f"runtime-upgrade:{cid}") as owner:
        if not owner or draining():
            return
        row = await get_computer(cid)
        if not row or not (job := jobs.pending(row)):
            return
        manager = ComputerManager.get_instance()
        options = tuple(job["options"])

        async def fail(exc: Exception) -> None:
            if await jobs.fail(cid, job) and job["phase"] == "restarting":
                await computer_start.report_start_failure(
                    cid, exc, upgrade_id=job["id"]
                )

        async def start():
            # The switch and its new phase were committed together. Fence any
            # pre-claim failure against that phase, including on the first pass.
            nonlocal job
            job = dict(job, phase="restarting")
            await computer_start.schedule_claimed(
                manager, cid, claim_guard=jobs.restart_guard(job)
            )

        try:
            with computer_cause("repair"):
                if job["phase"] == "restarting":
                    if row["status"] == "starting":
                        return
                    if "ssh_runtime_before_upgrade" in row["config"]:
                        if row["status"] == "stopped":
                            await account.refuse_machine_use("ssh", str(row["user_id"]))
                            await start()
                        return
                    # The claim already settled the selection. Only record the
                    # outcome here, even if someone started the old runtime.
                    cfg = row["provider_config"]
                    success = (
                        cfg.get("runtime_profile")
                        == ("minimal" if options else "full")
                        and set(cfg.get("runtime_options", [])) == set(options)
                    )
                    # A claimed start may fail after the scheduler returned.
                    # Its owner has already restored the prior selection.
                    # A cancelled claim records no failure on release.
                    retries = job.get("retries", 0)
                    if (
                        not success
                        and row["status"] == "stopped"
                        and (
                            row.get("start_failure") is None
                            or row["start_failure"].get("code") in UNANSWERED_CODES
                        )
                        and jobs.source(row) == job["source"]
                        and retries < 2
                    ):
                        await jobs.advance(cid, job, "switching", retries=retries + 1)
                        return
                    settled = await jobs.advance(
                        cid, job, None if success else "failed"
                    )
                    if settled and not success and row["status"] == "stopped":
                        await computer_start.report_start_failure(
                            cid, None, upgrade_id=job["id"]
                        )
                    return
                if (
                    row["status"] != "running" and job["phase"] != "switching"
                ) or jobs.source(row) != job["source"]:
                    await jobs.advance(cid, job, "failed")
                    return
                if job["phase"] == "switching" and row["status"] == "stopping":
                    # The stop owner or its reaper must settle the row first.
                    return
                if job["phase"] == "preparing":
                    await account.refuse_machine_use("ssh", str(row["user_id"]))
                    await manager.prepare_ssh_upgrade(row, options, operation=job["id"])
                    deadline = int(time.time()) + 300
                    if not await jobs.advance(cid, job, "waiting", deadline=deadline):
                        return
                    job = dict(job, phase="waiting", deadline=deadline)
                # Never time out a switch after it has stopped the computer.
                if row["status"] == "running" and time.time() >= job.get(
                    "deadline", float("inf")
                ):
                    await jobs.advance(cid, job, "failed")
                    return
                if draining() or await manager._machine_has_active_tasks(cid):
                    return
                await account.refuse_machine_use("ssh", str(row["user_id"]))
                if job["phase"] == "waiting":
                    if not await jobs.advance(cid, job, "switching"):
                        return
                    job = dict(job, phase="switching")
                # The decision lock rechecks this exact intent, including the
                # phase advanced above, before stopping any workspace.
                decided = {**row, "config": {**row["config"], "runtime_upgrade": job}}
                await manager.upgrade_ssh_runtime(decided, start=start, options=options)
        except RepairWaitingForWork:
            await jobs.advance(cid, job, "waiting")
        except (ComputerRepairRefused, SSHConnectError, SandboxTransientError) as exc:
            transient = (
                isinstance(exc, SandboxTransientError)
                or isinstance(exc, SSHConnectError)
                and exc.code in UNANSWERED_CODES
                or isinstance(exc, ComputerRepairRefused)
                and exc.code == "busy"
            )
            retries = job.get("retries", 0)
            if transient and retries < 2:
                await jobs.advance(cid, job, job["phase"], retries=retries + 1)
                return
            logger.info(
                "SSH upgrade refused for %s during %s: %s", cid, job["phase"], exc
            )
            await fail(exc)
        except Exception as exc:
            logger.exception("Could not upgrade SSH computer %s", cid)
            await fail(exc)
