"""At boot the bundled stdio servers are listed by one process, and one that
fails there is launched on its own, whose stderr names why."""

import asyncio
import os
import sys
import time

import pytest
from structlog.testing import capture_logs

from harness.config.core import CoreConfig, MCPConfig, MCPServerConfig
from harness.config.plugins import bundled_mcp_servers
from harness.config.utils import create_mcp_config
from harness.core import mcp_registry, mcp_shared_listing
from harness.core.mcp_registry import MCPRegistry

_SERVER = """
import os, pathlib, sys, time
pathlib.Path({log!r}).open("a").write(f"{name} {{os.getpid()}}\\n")
{before}
from mcp.server.mcpserver import MCPServer
from sibling import WHO
mcp = MCPServer("{name}")

@mcp.tool(description=os.environ.get("NOTE", "none") + " " + WHO)
def ask() -> str:
    return ""

if __name__ == "__main__":
    mcp.run(transport="stdio")
"""


@pytest.fixture
def bundles(tmp_path, monkeypatch):
    """Writes servers into bundle folders of their own and returns their configs."""
    monkeypatch.setenv("LANGALPHA_STDIO_OWN_PYTHON", "1")
    root = tmp_path / "plugins"
    root.mkdir()
    log = tmp_path / "starts"
    log.touch()

    def write(name: str, before: str = "", folder=root, **config) -> MCPServerConfig:
        bundle = folder / name
        bundle.mkdir(parents=True)
        (bundle / "sibling.py").write_text(f"WHO = {name!r}\n")
        script = bundle / "server.py"
        script.write_text(_SERVER.format(name=name, before=before, log=str(log)))
        return MCPServerConfig(
            name=name, transport="stdio", command="uv", args=["run", "python", str(script)],
            **{"listed_together": True, **config},
        )

    def starts() -> dict[str, list[str]]:
        seen: dict[str, list[str]] = {}
        for line in log.read_text().splitlines():
            name, pid = line.split()
            seen.setdefault(name, []).append(pid)
        return seen

    write.starts = starts
    write.root = root
    return write


async def _connected(*servers: MCPServerConfig, share_bundled: bool = True) -> MCPRegistry:
    config = CoreConfig.model_construct(mcp=MCPConfig(servers=list(servers)))
    registry = MCPRegistry(config)
    await registry.connect_all(share_bundled=share_bundled)
    await registry.freeze()
    return registry


def _notes(registry: MCPRegistry) -> dict[str, str]:
    return {name: c.tools[0].description for name, c in registry.connectors.items()}


@pytest.mark.asyncio
async def test_the_bundled_servers_share_one_process(bundles):
    a = bundles("a", env={"NOTE": "for a"})
    b = bundles("b")
    registry = await _connected(a, b)
    # Its own environment and its own siblings, whoever was imported before it.
    assert _notes(registry) == {"a": "for a a", "b": "none b"}
    assert registry.connectors["b"].server_info["name"] == "b"
    starts = bundles.starts()
    assert starts["a"] == starts["b"] and len(starts["a"]) == 1


@pytest.mark.asyncio
async def test_a_variable_a_server_sets_as_it_is_imported_reaches_no_other(bundles):
    a = bundles("a", before="os.environ['NOTE'] = os.environ['LEFT'] = 'left by a'")
    b = bundles("b", before="assert 'LEFT' not in os.environ")
    assert _notes(await _connected(a, b)) == {"a": "left by a a", "b": "none b"}
    starts = bundles.starts()
    assert starts["a"] == starts["b"]


@pytest.mark.asyncio
async def test_a_server_that_does_not_say_it_may_share_is_launched(bundles):
    added = bundles("added", listed_together=False)
    registry = await _connected(bundles("a"), added, bundles("b"))
    assert set(registry.connectors) == {"a", "added", "b"}
    starts = bundles.starts()
    assert starts["a"] == starts["b"] != starts["added"]


@pytest.mark.parametrize(
    "change, shares",
    [
        ({"description": "ours"}, True),
        ({"env": {"PYTHONOPTIMIZE": "1"}}, False),
        ({"args": ["run", "python", "ours.py"]}, False),
        ({"env": {"NOTE": "x"}, "listed_together": True}, True),
    ],
)
def test_a_shipped_server_the_deployment_relaunches_shares_nothing(change, shares):
    """Its bundle vouched for what it launches, not for what an override does."""
    name = _shipped()[0].name
    data = {"servers": [{"name": name, **change}], "tool_discovery_enabled": True}
    (server,) = [s for s in create_mcp_config(data).servers if s.name == name]
    assert server.listed_together is shares


@pytest.mark.asyncio
async def test_a_registry_that_keeps_its_connections_launches_each(bundles):
    await _connected(bundles("a"), bundles("b"), share_bundled=False)
    starts = bundles.starts()
    assert starts["a"] != starts["b"]


@pytest.mark.parametrize(
    "crash", ["raise ImportError('no such vendor')", "sys.exit(3)", "print('gone', file=sys.stderr, flush=True); os._exit(3)"]
)
@pytest.mark.asyncio
async def test_a_server_that_crashes_is_the_only_one_launched(bundles, crash):
    servers = [bundles("a"), bundles("bad", crash), bundles("y"), bundles("z")]
    with capture_logs() as logs:
        registry = await _connected(*servers)
    # The shared process's stderr may be a neighbour's.
    (fell_back,) = [e for e in logs if e["event"].startswith("Could not list a bundled")]
    assert fell_back["server"] == "bad" and "stderr_tail" not in fell_back
    assert _notes(registry) == {"a": "none a", "y": "none y", "z": "none z"}
    # The two after it share a new process: the crash left its modules half imported.
    starts = bundles.starts()
    assert starts["y"] == starts["z"] and not {*starts["a"]} & {*starts["z"]}
    assert {name: len(pids) for name, pids in starts.items()} == {"a": 1, "bad": 2, "y": 1, "z": 1}
    # Named by its own launch, from its own stderr.
    (failed,) = [e for e in logs if e["event"] == "Failed to connect to MCP server"]
    assert failed["server"] == "bad"
    assert "exited before completing the MCP handshake" in failed["diagnosis"]
    if "sys.exit" not in crash:
        assert "no such vendor" in failed["stderr_tail"] or "gone" in failed["stderr_tail"]


@pytest.mark.asyncio
async def test_after_a_second_crash_the_rest_are_launched(bundles):
    """What breaks two may break all, and each new process would cost its imports again."""
    crash = "raise ImportError('no such vendor')"
    registry = await _connected(*(bundles(n, crash if n in "bc" else "") for n in "abcde"))
    assert set(registry.connectors) == {"a", "d", "e"}
    starts = bundles.starts()
    assert starts["d"] != starts["e"] and len(starts["d"]) == len(starts["e"]) == 1


@pytest.mark.asyncio
async def test_an_answer_nobody_can_read_leaves_each_to_its_launch(bundles, monkeypatch):
    async def garbled(servers, **_):
        for name in servers:
            yield name, {"tools": [{"nameless": 1}], "server_info": None}

    monkeypatch.setattr(mcp_registry, "list_together", garbled)
    assert _notes(await _connected(bundles("a"), bundles("b"))) == {"a": "none a", "b": "none b"}


@pytest.mark.skipif(os.name != "posix", reason="reads the process table by signal")
@pytest.mark.asyncio
async def test_a_server_that_hangs_there_is_given_up_on(bundles, monkeypatch):
    monkeypatch.setattr(mcp_shared_listing, "LISTING_SILENCE_S", 5.0)
    # Hangs only where it shares the process, so its own launch can answer.
    hang = "if __name__ != '__main__': time.sleep(600)"
    started = time.monotonic()
    registry = await _connected(bundles("a"), bundles("slow", hang), bundles("z"))
    assert set(registry.connectors) == {"a", "slow", "z"}
    assert time.monotonic() - started < 60
    stuck = int(bundles.starts()["slow"][0])
    with pytest.raises(ProcessLookupError):
        os.kill(stuck, 0)


@pytest.mark.asyncio
async def test_a_process_that_cannot_start_leaves_every_server_to_its_launch(bundles, monkeypatch):
    launch = mcp_registry._stdio_launch
    monkeypatch.setattr(
        mcp_registry,
        "_stdio_launch",
        lambda command, args: ("/no/such/python", args)
        if "mcp_list_together" in args[-1]
        else launch(command, args),
    )
    registry = await _connected(bundles("a"), bundles("b"))
    assert set(registry.connectors) == {"a", "b"}


@pytest.mark.asyncio
async def test_keys_stay_off_the_command_line(bundles, monkeypatch):
    seen: list[tuple] = []
    spawn = asyncio.create_subprocess_exec

    async def record(*args, **kwargs):
        seen.append((args, kwargs["env"]))
        return await spawn(*args, **kwargs)

    monkeypatch.setattr(mcp_shared_listing.asyncio, "create_subprocess_exec", record)
    await _connected(bundles("a", env={"NOTE": "sk-secret"}), bundles("b"))
    ((args, env),) = seen
    assert args[0] == sys.executable
    assert "sk-secret" not in repr(args) and "sk-secret" not in repr(env)


def _shipped() -> list[MCPServerConfig]:
    return [s for s in bundled_mcp_servers() if s.listed_together]


@pytest.mark.parametrize("keys", [False, True])
@pytest.mark.asyncio
async def test_every_shipped_server_lists_there_what_it_lists_alone(keys, monkeypatch):
    """The agent is told what this list says, and the sandbox runs each server alone."""
    shipped = _shipped()
    assert shipped and all(mcp_shared_listing.bundled_script(s) for s in shipped)
    for server in shipped:
        for name in server.env or {}:
            monkeypatch.delenv(name, raising=False)
    if keys:
        monkeypatch.setenv("FMP_API_KEY", "k")
        monkeypatch.setenv("EDGAR_IDENTITY", "Someone someone@example.com")
        monkeypatch.setenv("LANGALPHA_DATA_URL", "http://127.0.0.1:9")
        monkeypatch.setenv("LANGALPHA_DATA_BARS_DAILY_MARKETS", "us")
        monkeypatch.setenv("LANGALPHA_DATA_BARS_INTRADAY_MARKETS", "us")
    with capture_logs() as logs:
        shared = await _connected(*shipped)
    assert not [e for e in logs if e["log_level"] in ("warning", "error")]
    alone = await _connected(*shipped, share_bundled=False)

    def held(registry: MCPRegistry) -> dict:
        return {name: (c.server_info, [vars(t) for t in c.tools]) for name, c in registry.connectors.items()}

    assert held(shared) == held(alone)
    assert set(held(shared)) == {s.name for s in shipped}
