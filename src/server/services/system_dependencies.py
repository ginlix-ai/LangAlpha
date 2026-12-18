"""Read Linux system tools through the helper's negotiated transport."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from fastapi import HTTPException

from src.server.database import helper_inventory
from src.server.models.computer_ssh import SystemDependencies
from src.server.services.ssh_tunnel_reach import tunnel_of

if TYPE_CHECKING:
    from src.server.services.computer_manager import ComputerManager


async def _probe(tunnel: str, computer: str, owner: str) -> SystemDependencies | None:
    try:
        # Bound pool checkout and the tunnel row lock separately from the
        # helper's deadline, which starts only once the request is recorded.
        async with asyncio.timeout(2):
            generation = await helper_inventory.request(tunnel, computer, owner)
        if generation is None:
            return None
        delay = 0.1
        async with asyncio.timeout(helper_inventory.PROBE_SECONDS + 2):
            while True:
                await asyncio.sleep(delay)
                report = await helper_inventory.result(
                    tunnel, computer, owner, generation
                )
                if report is not None:
                    if not report:
                        raise HTTPException(
                            status_code=502,
                            detail="Inventory unavailable. Check again.",
                        )
                    return SystemDependencies.model_validate(report, strict=True)
                delay = min(1, delay * 2)
    except helper_inventory.ControlWithdrawn:
        return None
    except TimeoutError:
        raise HTTPException(
            status_code=504, detail="Check the computer connection and retry."
        ) from None


async def system_dependencies(
    computer: dict, owner: str, manager: ComputerManager
) -> SystemDependencies | None:
    try:
        if tunnel := tunnel_of(computer):
            result = await _probe(tunnel, str(computer["computer_id"]), owner)
            if result is not None:
                return result
        report = await manager.ssh_system_dependencies(computer)
        if report is None:
            return None
        return SystemDependencies.model_validate_json(report, strict=True)
    except helper_inventory.BindingChanged:
        raise HTTPException(
            status_code=409, detail="Computer changed. Refresh and retry."
        ) from None
    except ValueError:
        raise HTTPException(
            status_code=502, detail="Invalid helper inventory."
        ) from None
