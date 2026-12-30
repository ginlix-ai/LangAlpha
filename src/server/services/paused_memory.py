"""Letting go of the memory a long-stopped computer still holds.

A stop on some kinds is a pause: the computer comes back with its processes
running, and the provider bills the memory it keeps meanwhile. Past the kind's
``keep_memory_hours`` a start is unlikely to miss that memory, so the sandbox
is stopped outright and only its disk is kept.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from harness.core.sandbox.providers import MEMORY_KEEPING_KINDS
from harness.core.sandbox.runtime import SandboxFailureKind, SandboxProvider

logger = logging.getLogger(__name__)

# What one computer may take. Its row is locked meanwhile, so a start waits.
RELEASE_TIMEOUT_S = 30.0


class _AtWork(Exception):
    """The sandbox is not at rest, so its memory stays."""


async def release_paused_memory(
    provider_for: Callable[[dict[str, Any]], SandboxProvider],
    keep_hours_for: Callable[[dict[str, Any]], float],
) -> int:
    """Release every computer stopped longer than its settings keep memory for;
    returns how many. Every worker may run it: a row lock has one take each."""
    from src.server.database import paused_memory as db

    now = datetime.now(UTC)
    released = 0
    for computer in await db.list_computers_holding_memory(MEMORY_KEEPING_KINDS):
        computer_id = str(computer["computer_id"])
        try:
            if now - computer["stopped_at"] < timedelta(hours=keep_hours_for(computer)):
                continue
            released += await _release(computer, provider_for(computer))
        except _AtWork:
            logger.warning(f"Computer {computer_id} reads stopped but its sandbox is not at rest")
        except Exception as e:  # noqa: BLE001 - the next pass tries again
            logger.warning(f"Could not release the memory of computer {computer_id}: {e!r}")
    if released:
        logger.info(f"Released the memory of {released} long-stopped computers")
    return released


async def _release(computer: dict[str, Any], provider: SandboxProvider) -> bool:
    from src.server.database import paused_memory as db

    ref = str(computer["provider_ref"])
    async with db.releasing_memory(
        str(computer["computer_id"]), ref, computer["stopped_at"]
    ) as held:
        if not held:
            return False
        try:
            async with asyncio.timeout(RELEASE_TIMEOUT_S):
                runtime = await provider.get(ref)
                if not await runtime.release_memory():
                    raise _AtWork
        except Exception as e:
            # A sandbox that is gone holds nothing; its next start says so.
            if provider.classify_error(e) is not SandboxFailureKind.SANDBOX_GONE:
                raise
    return True
