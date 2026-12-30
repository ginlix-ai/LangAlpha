"""Copying one Daytona sandbox's disk onto another.

Daytona starts a copy of a sandbox only at the disk size it had, so a sandbox
of another size is a new one filled from the old. The two talk directly, over
a signed link to a port of the old one (``_disk_copy_script.py``), so nothing
passes through this server and no storage is needed.
"""

from __future__ import annotations

import asyncio
import json
import secrets
import shlex
from pathlib import Path

import structlog

from harness.core.sandbox.providers._client_lifetime import shielded
from harness.core.sandbox.providers.daytona_v2_runtime import DaytonaV2Runtime
from harness.core.sandbox.runtime import DiskCopyTooLarge

logger = structlog.get_logger(__name__)

_SCRIPT = Path(__file__).with_name("_disk_copy_script.py").read_text(encoding="utf-8")
_RUN = "python3 -I -c " + shlex.quote(_SCRIPT)
# At the 40 to 70 MB/s measured, about 100 GB.
_COPY_TIMEOUT_S = 40 * 60


async def copy_disk(source: DaytonaV2Runtime, target: DaytonaV2Runtime) -> None:
    """Make *target*'s disk the same as *source*'s, which is left stopped.

    *source* is booted afresh first, so that no program of its owner's is
    writing while it is read. What belongs to the running system, ``/tmp``
    and what its Docker holds stay behind.

    Raises:
        DiskCopyTooLarge: What is on *source* does not fit *target*.
    """
    try:
        await source.stop(force=True)
        await source.start()
        await _copy(source, target)
    finally:
        await shielded(_rest(source))


async def _rest(source: DaytonaV2Runtime) -> None:
    try:
        await source.stop(force=True)
    except Exception as e:  # noqa: BLE001 - its idle timer pauses it, and the copy's outcome stands
        logger.warning("Could not stop a copied Daytona sandbox", sandbox_id=source.id, error=str(e))


async def _copy(source: DaytonaV2Runtime, target: DaytonaV2Runtime) -> None:
    token = secrets.token_urlsafe(32)
    port_file = f"/tmp/.disk-copy-{secrets.token_hex(8)}"
    served = await source.exec(
        f"setsid -f {_RUN} serve {port_file} >/dev/null 2>&1 </dev/null; "
        f"for i in $(seq 100); do [ -f {port_file} ] && break; sleep 0.1; done; cat {port_file}",
        timeout=30,
        env={"DISK_COPY_TOKEN": token},
    )
    if served.exit_code or not served.stdout.strip().isdigit():
        raise RuntimeError(f"the old sandbox could not serve its disk: {served.stdout[-300:]}")
    link = await source.get_preview_url(int(served.stdout), expires_in=_COPY_TIMEOUT_S + 60)
    async with asyncio.timeout(_COPY_TIMEOUT_S + 60):
        result = await target.exec(
            f"{_RUN} pull",
            timeout=_COPY_TIMEOUT_S,
            env={"DISK_COPY_TOKEN": token, "DISK_COPY_URL": link.url},
        )
    try:
        answer = json.loads(result.stdout.strip().rpartition("\n")[2])
    except ValueError:
        answer = {"error": f"exit {result.exit_code}: {result.stdout[-300:]}"}
    if small := answer.get("too_small"):
        raise DiskCopyTooLarge(**small)
    if "error" in answer:
        raise RuntimeError(f"could not copy a Daytona sandbox's disk: {answer['error']}")
    logger.info("Copied a Daytona sandbox's disk", source=source.id, target=target.id, **answer)
