"""Read Linux system tools through the helper's negotiated transport."""

from __future__ import annotations

import asyncio
import base64
from typing import TYPE_CHECKING

from fastapi import HTTPException

from src.server.database import helper_inventory
from src.server.models.computer_ssh import SystemDependencies
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.ssh_tunnel_report import signed_text, verifies

if TYPE_CHECKING:
    from src.server.services.computer_manager import ComputerManager


def _verified_report(report: dict, host_key: str) -> SystemDependencies:
    # Each computer sharing a probe has its own pinned SSH host key. The
    # tunnel login alone cannot vouch for the forwarded machine.
    body = report.get("report")
    signature = report.get("signature")
    challenge = report.get("id")
    if not all(isinstance(v, str) for v in (body, signature, challenge)):
        raise ValueError("Unsigned inventory")
    signed = signed_text("langalpha-inventory-v1", challenge, body.encode())
    raw = base64.b64decode(signature, validate=True)
    if not any(verifies(line, raw, signed) for line in host_key.splitlines() if line.strip()):
        raise ValueError("Invalid inventory signature")
    return SystemDependencies.model_validate_json(body, strict=True)


async def _probe(
    tunnel: str, computer: str, owner: str, host_key: str
) -> SystemDependencies | None:
    try:
        # Bound pool checkout and the tunnel row lock separately from the
        # helper's deadline, which starts only once the request is recorded.
        async with asyncio.timeout(2):
            generation = await helper_inventory.request(
                tunnel, computer, owner, host_key=host_key
            )
        if generation is None:
            return None
        delay = 0.1
        async with asyncio.timeout(helper_inventory.PROBE_SECONDS + 2):
            while True:
                await asyncio.sleep(delay)
                report = await helper_inventory.result(
                    tunnel, computer, owner, generation, host_key=host_key
                )
                if report is not None:
                    if not report:
                        return None
                    try:
                        return _verified_report(report, host_key)
                    except ValueError:
                        # A shared reply cannot speak for a different pin.
                        # Ask this reader's authenticated SSH endpoint directly.
                        return None
                delay = min(1, delay * 2)
    except TimeoutError:
        raise HTTPException(
            status_code=504, detail="Check the computer connection and retry."
        ) from None


async def system_dependencies(
    computer: dict, owner: str, manager: ComputerManager
) -> SystemDependencies | None:
    try:
        host_key = (computer.get("provider_config") or {}).get("host_key")
        if host_key and (tunnel := tunnel_of(computer)):
            result = await _probe(tunnel, str(computer["computer_id"]), owner, host_key)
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
