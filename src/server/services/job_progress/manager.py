"""Which computers this worker follows progress on.

Each worker scans the computers with followed jobs (``registry``) every
``SCAN_S`` and takes those no worker follows, up to the configured cap
(``sandbox.progress_followers_max``), by a Redis lease it renews every
``registry.LEASE_RENEW_S``: one worker follows a computer at a time, and one
that dies or drains hands it on within a lease. A follow pokes the manager of
the worker that took it, so a job's first update waits for no scan. A lease
lost stops its follower at once. Execution context only: the registry and
the leases are what every worker reads.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Dict, Optional, Set

from src.server.services.job_progress import registry
from src.server.services.job_progress.follower import Follower
from src.server.services.job_progress.pace import sandbox_settings

logger = logging.getLogger(__name__)

_LOG = "[PROGRESS]"

#: How often the followed computers are scanned for one no worker follows.
SCAN_S = 2.0
#: How long a computer whose follower stopped with jobs still followed (it
#: was starting, stopping or away) waits before a scan takes it again.
COOLDOWN_S = 30.0


class ProgressFollowers:
    _instance: Optional["ProgressFollowers"] = None

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._following: Dict[str, asyncio.Task] = {}
        self._trying: Set[str] = set()
        self._cooling: Dict[str, float] = {}
        self._pokes: Set[asyncio.Task] = set()

    @classmethod
    def get_instance(cls) -> "ProgressFollowers":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.ensure_future(self._scan())

    async def stop(self) -> None:
        # Pokes too: one still taking a lease would start a follower once
        # this returned. A lease taken as it was cancelled runs out on its own.
        tasks = [
            t for t in (self._task, *self._pokes, *self._following.values()) if t is not None
        ]
        self._task = None
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    @property
    def following(self) -> Set[str]:
        return set(self._following)

    def poke(self, computer_id: str) -> None:
        """Try to follow ``computer_id`` now, as a follow there asks."""
        if self._task is None:
            return
        self._cooling.pop(computer_id, None)
        task = asyncio.ensure_future(self._try(computer_id))
        self._pokes.add(task)
        task.add_done_callback(self._pokes.discard)

    async def _scan(self) -> None:
        while True:
            try:
                now = time.monotonic()
                self._cooling = {c: t for c, t in self._cooling.items() if t > now}
                for computer_id in await registry.followed_computers():
                    if self._cooling.get(computer_id, 0.0) > now:
                        continue
                    await self._try(computer_id)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - the next scan tries again
                logger.warning(f"{_LOG} scan failed ({type(e).__name__}: {e})")
            await asyncio.sleep(SCAN_S)

    async def _try(self, computer_id: str) -> None:
        # A lease being taken holds its place under the cap, so pokes that
        # land together never start more followers than it allows.
        if (
            computer_id in self._following
            or computer_id in self._trying
            or len(self._following) + len(self._trying)
            >= sandbox_settings().progress_followers_max
        ):
            return
        self._trying.add(computer_id)
        try:
            token = uuid.uuid4().hex
            if not await registry.take_lease(computer_id, token):
                return
            self._following[computer_id] = asyncio.ensure_future(self._hold(computer_id, token))
        except Exception as e:  # noqa: BLE001 - the next scan tries again
            logger.debug(f"{_LOG} lease on {computer_id} not taken: {e}")
        finally:
            self._trying.discard(computer_id)

    async def _hold(self, computer_id: str, token: str) -> None:
        """Run the computer's follower while the lease holds. One that
        stopped with jobs still followed (the computer starting, stopping or
        away) cools down before a scan takes it again; one that ran out of
        jobs does not, so the next job there is followed at once."""
        follower = asyncio.ensure_future(Follower(computer_id, token).run())
        try:
            while True:
                done, _ = await asyncio.wait({follower}, timeout=registry.LEASE_RENEW_S)
                if done:
                    break
                try:
                    held = await registry.renew_lease(computer_id, token)
                except Exception as e:  # noqa: BLE001 - unsure is lost: two must never follow
                    logger.debug(f"{_LOG} lease on {computer_id} not renewed: {e}")
                    held = False
                if not held:
                    logger.info(f"{_LOG} lease on computer {computer_id} lost; following stops")
                    break
        finally:
            follower.cancel()
            await asyncio.gather(follower, return_exceptions=True)
            drained = False
            if follower.done() and not follower.cancelled():
                if e := follower.exception():
                    logger.warning(
                        f"{_LOG} follower of {computer_id} ended ({type(e).__name__}: {e})"
                    )
                else:
                    drained = bool(follower.result())
            self._following.pop(computer_id, None)
            if not drained:
                self._cooling[computer_id] = time.monotonic() + COOLDOWN_S
            try:
                await asyncio.shield(registry.release_lease(computer_id, token))
            except Exception as e:  # noqa: BLE001 - it runs out on its own
                logger.debug(f"{_LOG} lease on {computer_id} not released: {e}")
