"""The bundled MCP servers' tools, listed by one process instead of one each.

Boot only reads what these servers list and then stops them, and nine
processes that each import the MCP SDK, most of them pandas too, cost more than
the rest of the boot's own work. One process imports them all
(:mod:`mcp_list_together`).

This is a shortcut, never the only way. The process ends at the first server it
cannot list, which is then launched on its own as it always was: a server that
crashes or hangs is handled, and its failure named, by the launch that has its
stderr. The lists before it were read before it was imported, and those after
it come from a new process.

Servers in one process can see what another left in it, so only those whose
bundle says they may share it (``listed_together``): a test holds the list each
shipped one gives here equal to the one it gives alone. Any other is launched.
"""

import asyncio
import json
import os
import signal
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import structlog

from harness.config.core import MCPServerConfig

from .mcp_diagnostics import StderrTail
from .mcp_schema import LIST_MAX_BYTES

logger = structlog.get_logger(__name__)

_SCRIPT = Path(__file__).with_name("mcp_list_together.py")

# How long one server may take to follow the one before it. Only one that hangs
# spends it. The first has the shared imports to do, on however little CPU.
LISTING_SILENCE_S = 30.0


def bundled_script(config: MCPServerConfig) -> Path | None:
    """The file ``config`` runs, when it says it may be listed beside others
    (``listed_together``) and is launched as a bundle's servers are; None for
    any other server."""
    if not config.listed_together or config.source != "builtin":
        return None
    args = [str(arg) for arg in config.args or ()]
    if config.transport != "stdio" or config.command != "uv" or args[:2] != ["run", "python"]:
        return None
    if len(args) != 3:
        return None
    script = Path(args[2]).resolve()
    return script if script.is_file() else None


async def list_together(
    servers: dict[str, dict[str, Any]],
    *,
    launch: Callable[[str, list[str]], tuple[str, list[str]]],
    env: dict[str, str],
) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    """Each of ``servers`` (name -> ``{"script", "env"}``) in turn, with its
    ``{"tools", "server_info"}`` as the wire spells them. Ends early at the
    first that cannot be listed.

    ``launch`` turns the declared command into the one this process runs, so
    the servers are imported by the interpreter that would have launched them.
    """
    # -P: the script's own folder stays off the path, or a harness module could
    # be found in place of a library of the same name.
    command, args = launch("uv", ["run", "python", "-P", str(_SCRIPT)])
    stderr = StderrTail()
    process: asyncio.subprocess.Process | None = None
    name = None
    try:
        process = await asyncio.create_subprocess_exec(
            command, *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=stderr.writer,
            env=env,
            limit=LIST_MAX_BYTES,
            # A group of its own: ``uv run`` is the servers' parent, and
            # killing it alone would leave a hung one running.
            start_new_session=True,
        )
        assert process.stdin is not None and process.stdout is not None
        # Over stdin: a server's env holds keys, and argv is readable by
        # every process on the machine.
        process.stdin.write(json.dumps([{"name": n, **s} for n, s in servers.items()]).encode())
        process.stdin.close()
        for name in servers:
            async with asyncio.timeout(LISTING_SILENCE_S):
                line = await process.stdout.readline()
            if not line:
                raise RuntimeError("the process ended")
            yield name, json.loads(line)
    except Exception as e:  # noqa: BLE001 - the caller launches the server
        if process is not None:
            await _stop(process)
        # Without the stderr, which may be a neighbour's: its own launch says why.
        logger.warning(
            "Could not list a bundled MCP server beside the others; launching it",
            server=name,
            error=f"{type(e).__name__}: {e}",
        )
    finally:
        if process is not None:
            await _stop(process)
        stderr.close()


async def _stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
    except ProcessLookupError:
        pass
    await process.wait()
