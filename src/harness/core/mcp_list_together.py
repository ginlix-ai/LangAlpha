"""Lists the tools of several bundled MCP servers from one process.

Run as a script by :mod:`mcp_shared_listing`, never imported by the backend. A
server's own work at start is nearly all imports (the MCP SDK, pandas,
yfinance) that its neighbours repeat, so importing them once is what saves the
time. Each server still answers over a real client session, in memory, so its
list is the one its own process would send.

Reads ``[{"name", "script", "env"}]`` from stdin and writes a line of JSON for
each server, in that order, as it is listed. The first that cannot be ends the
process: what it left half imported would be in the modules of those after it.
Imports nothing of the harness: that package would cost more than the servers.
"""

import asyncio
import importlib.util
import json
import os
import sys
import traceback
from pathlib import Path
from typing import Any

from mcp.client import Client


def _load(script: Path) -> Any:
    """``script`` as a module, with its folder first on the path as a launch has it."""
    spec = importlib.util.spec_from_file_location(f"listed_{script.stem}", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    sys.path.insert(0, str(script.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(script.parent))
        # Each bundle has a ``_bootstrap`` of its own: the next one's must not
        # resolve to this one's.
        for name, loaded in list(sys.modules.items()):
            origin = getattr(loaded, "__file__", None)
            if loaded is not module and origin and Path(origin).parent == script.parent:
                del sys.modules[name]
    return module


async def _list(server: dict[str, Any]) -> dict[str, Any]:
    before = dict(os.environ)
    os.environ.update(server["env"])
    try:
        async with Client(_load(Path(server["script"])).mcp) as client:
            page = await client.list_tools()
            if page.next_cursor is not None:
                raise RuntimeError("its tool list has more than one page")
            return {
                "tools": [t.model_dump(mode="json", by_alias=True, exclude_none=True) for t in page.tools],
                "server_info": client.server_info.model_dump(mode="json", by_alias=True, exclude_none=True),
            }
    finally:
        # All of it: a server may set a variable of its own as it is imported.
        os.environ.clear()
        os.environ.update(before)


async def _main() -> None:
    servers = json.load(sys.stdin)
    # The answer gets the pipe to itself: a server that prints as it is
    # imported writes to stderr.
    answer = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    for server in servers:
        try:
            print(json.dumps(await _list(server)), file=answer, flush=True)
        except BaseException:
            traceback.print_exc()
            sys.stderr.flush()
            os._exit(1)
    # Past any thread a server left running: the answers are out.
    os._exit(0)


if __name__ == "__main__":
    asyncio.run(_main())
