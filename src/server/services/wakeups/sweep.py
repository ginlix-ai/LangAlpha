"""The clock side of wakeups: fire what has come due, in every worker.

Each pass consumes the timer slots that are due, answers for the slots whose
check could not be run (``check_job.settle_dead_checks``), runs each running pack
kind's own sweep (``WakeupKind.sweep``: a reminder that a wakeup is about to
lapse, a fire its own service could not make), and closes the pack kinds'
wakeups whose window passed. Every one of those is a guarded UPDATE that
enqueues its notice in the same transaction, so every worker sweeps at once
and none doubles another's fire; nothing is kept between passes, and a
sweeper that is down only makes a fire late (a late pass consumes the slots
it missed, the middle ones as skips).
"""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Optional

logger = logging.getLogger(__name__)

_LOG = "[WakeupSweeper]"

INTERVAL = 10.0
# Spread so the workers' passes do not land on the database together.
JITTER = 2.0
STOP_GRACE = 10.0


class WakeupSweeper:
    _instance: Optional["WakeupSweeper"] = None

    @classmethod
    def get_instance(cls) -> "WakeupSweeper":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._stopping = asyncio.Event()

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping.clear()
            self._task = asyncio.create_task(self._loop(), name="wakeup-sweeper")

    async def stop(self) -> None:
        self._stopping.set()
        task, self._task = self._task, None
        if task is None:
            return
        try:
            await asyncio.wait_for(task, timeout=STOP_GRACE)
        except (TimeoutError, asyncio.TimeoutError):
            logger.warning(f"{_LOG} exceeded stop grace")
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.warning(f"{_LOG} raised during stop", exc_info=True)

    async def _loop(self) -> None:
        while not self._stopping.is_set():
            try:
                await asyncio.wait_for(
                    self._stopping.wait(), timeout=INTERVAL + random.uniform(0, JITTER)
                )
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error(f"{_LOG} pass failed", exc_info=True)

    async def sweep_once(self) -> dict[str, int]:
        """One pass; how many slots fired and were skipped, how many dead
        checks were answered for, each running kind's own counts, and how many
        wakeups were closed. Each step stands alone, so a failure in one
        leaves the others to run."""
        from src.server.database.wakeups import fire as fire_db
        from src.server.ports.outbox import nudge
        from src.server.services.wakeups.check_job import settle_dead_checks
        from src.tools.wakeups import kinds

        counts = {"fired": 0, "skipped": 0}
        try:
            slots = await fire_db.fire_due_slots()
            counts["fired"] = sum(1 for row in slots if row.get("fired"))
            counts["skipped"] = len(slots) - counts["fired"]
        except Exception:
            logger.error(f"{_LOG} timer slots failed", exc_info=True)
        counts["dead_checks"] = 0
        try:
            counts["dead_checks"] = await settle_dead_checks()
        except Exception:
            logger.error(f"{_LOG} settling dead checks failed", exc_info=True)
        swept: dict[str, int] = {}
        try:
            sweeps = kinds.sweeps()
        except Exception:
            logger.error(f"{_LOG} pack wakeup kinds failed", exc_info=True)
            sweeps = ()
        for kind, sweep in sweeps:
            try:
                swept.update(await sweep())
            except Exception:
                logger.error(f"{_LOG} {kind} wakeups failed", exc_info=True)
        counts.update(swept)
        counts["expired"] = 0
        try:
            counts["expired"] = await fire_db.expire_due_wakeups(kinds.pack_kinds())
        except Exception:
            logger.error(f"{_LOG} closing lapsed wakeups failed", exc_info=True)

        # Closing sends no notice, so only a fire or a kind's own work does.
        if counts["fired"] or any(swept.values()):
            nudge()
        if any(counts.values()):
            logger.info(
                f"{_LOG} " + " ".join(f"{name}={count}" for name, count in counts.items())
            )
        return counts
