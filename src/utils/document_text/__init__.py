"""The text of a Word or PDF file, read in a child process (``child``)
bounded in memory, time and output, so a hostile file costs that child and
never the worker."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Literal

from src.utils.document_text import child
from src.utils.document_text.child import STATUSES, Status

logger = logging.getLogger(__name__)

__all__ = ["Kind", "read_document"]

Kind = Literal["pdf", "docx"]

#: Address space a child reading one file may take (Linux only). The child
#: starts at about 95 MiB with the PDF readers loaded.
MEMORY_BYTES = 512 * 1024 * 1024
#: A killed child is reaped by the loop either way; the wait can outlast it
#: where a paused stdout reader never sees the pipe close.
_REAP_WAIT_S = 5.0

_CHILD = str(Path(child.__file__).resolve())


def _child_env() -> dict[str, str]:
    """The worker's import path, so the child finds the PDF readers as the
    worker would (``-P`` keeps the child's own folder off it), and nothing
    else the worker holds: the child parses bytes anyone may have uploaded."""
    env = {k: v for k in ("PATH", "LANG", "LC_ALL") if (v := os.environ.get(k)) is not None}
    env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
    return env


def _kill(proc: asyncio.subprocess.Process) -> None:
    """The child and the fork PDFium reads in, which outlives it on macOS."""
    with contextlib.suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)


async def read_document(
    kind: Kind, data: bytes, *, text_cap: int, deadline: float
) -> tuple[Status, str | None, bool]:
    """``(status, text, truncated)``, the text at most ``text_cap`` bytes. A
    child killed at ``deadline`` seconds, or one that dies without an
    answer, is ``failed``."""
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-P",
        _CHILD,
        kind,
        str(MEMORY_BYTES),
        str(text_cap),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=_child_env(),
        start_new_session=True,
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(data), deadline)
    except TimeoutError:
        _kill(proc)
        try:
            await asyncio.wait_for(proc.wait(), _REAP_WAIT_S)
        except TimeoutError:
            pass
        logger.info("[Document] %s reading stopped at its deadline", kind)
        return child.FAILED, None, False
    except BaseException:
        # Cancelled: no child outlives the task that started it.
        if proc.returncode is None:
            _kill(proc)
        raise
    head, _, body = out.partition(b"\n")
    said, _, cut = head.decode("ascii", "replace").partition(" ")
    status = next((s for s in STATUSES if s == said), None)
    if proc.returncode != 0 or status is None:
        logger.info("[Document] %s reading child ended %s", kind, proc.returncode)
        return child.FAILED, None, False
    if status != child.OK:
        return status, None, False
    return child.OK, body[:text_cap].decode("utf-8", "replace"), cut == "1"
