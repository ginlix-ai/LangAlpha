"""A key saved after boot turns MCP servers on or off for new sessions.

Sessions borrow the global registry frozen at boot, so the config alone does
not reach them: a successor is published with the newly enabled servers
connected and the disabled ones gone, the others kept as they were. One
turned on while it is down, or awaiting a credential, is carried on the
successor and healed as a server down at boot is.
"""

import asyncio
from types import SimpleNamespace

import pytest
import pytest_asyncio
from pydantic import BaseModel

import harness.core.mcp_registry as mcp_registry
from harness.agent.host import CredentialPending
from harness.config.core import MCPConfig, MCPServerConfig
from harness.core.mcp_registry import (
    MCPRegistry,
    MCPServerConnector,
    follow_config,
    get_global_registry,
    set_global_registry,
    stop_healing,
)
from harness.core.mcp_schema import MCPToolInfo

pytestmark = pytest.mark.asyncio


class _Config(BaseModel):
    mcp: MCPConfig


@pytest.fixture
def connects(monkeypatch):
    """The servers each connect attempt reached, failing those named in
    ``down`` and leaving those in ``awaiting`` awaiting a credential."""
    monkeypatch.setattr(mcp_registry, "_GLOBAL_REGISTRY", None)
    seen = SimpleNamespace(names=[], down=set(), awaiting=set())

    async def fake_connect(self, timeout=None):
        seen.names.append(self.config.name)
        if self.config.name in seen.awaiting:
            self.credential_pending = True
            self.failure_reason = "awaiting a credential: nobody yet"
            raise CredentialPending("nobody yet")
        if self.config.name in seen.down:
            self.failure_reason = "refused"
            raise RuntimeError("refused")
        self.tools = [
            MCPToolInfo(name="get", description="", input_schema={}, server_name=self.config.name)
        ]

    async def fake_exit(self, *exc):
        self.session = None

    monkeypatch.setattr(MCPServerConnector, "connect", fake_connect)
    monkeypatch.setattr(MCPServerConnector, "__aexit__", fake_exit)
    return seen


def _server(name: str, enabled: bool = True) -> MCPServerConfig:
    return MCPServerConfig(
        name=name, transport="http", url=f"http://127.0.0.1:1/{name}", source="builtin", enabled=enabled
    )


def _config(*servers: MCPServerConfig) -> _Config:
    return _Config(mcp=MCPConfig(servers=list(servers)))


def _booted(config: _Config) -> MCPRegistry:
    registry = MCPRegistry(config)
    for server in config.mcp.servers:
        if server.enabled:
            registry.connectors[server.name] = MCPServerConnector(server)
    registry._frozen = True
    set_global_registry(registry)
    return registry


async def test_a_server_turned_on_is_connected_in_config_order(connects):
    booted = _booted(_config(_server("price"), _server("crawl", enabled=False), _server("news")))

    await follow_config(_config(_server("price"), _server("crawl"), _server("news")))

    successor = get_global_registry()
    assert successor is not booted and successor._frozen
    assert list(successor.connectors) == ["price", "crawl", "news"]
    assert connects.names == ["crawl"]
    assert successor.connectors["price"] is booted.connectors["price"]
    assert [t.name for t in successor.connectors["crawl"].tools] == ["get"]


async def test_a_server_turned_off_leaves_the_registry(connects):
    _booted(_config(_server("price"), _server("crawl")))

    await follow_config(_config(_server("price"), _server("crawl", enabled=False)))

    assert list(get_global_registry().connectors) == ["price"]
    assert connects.names == []


@pytest_asyncio.fixture
async def healing(monkeypatch):
    """The background heal, on a clock short enough to watch."""
    monkeypatch.setattr(mcp_registry, "HEAL_INITIAL_DELAY_S", 0.01)
    monkeypatch.setattr(mcp_registry, "HEAL_MAX_DELAY_S", 0.01)
    yield
    await stop_healing()


async def _until(condition) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.01)


async def test_a_turned_on_server_that_is_down_is_healed(connects, healing):
    connects.down.add("crawl")
    _booted(_config(_server("price"), _server("crawl", enabled=False)))

    await follow_config(_config(_server("price"), _server("crawl")))

    successor = get_global_registry()
    assert list(successor.connectors) == ["price"]
    assert successor.failed_builtin_remote == {"crawl": "refused"}

    connects.down.clear()
    await _until(lambda: "crawl" in get_global_registry().connectors)

    assert get_global_registry().failed_builtin_remote == {}


async def test_a_turned_on_server_awaiting_a_credential_comes_up_once_there_is_one(
    connects, healing
):
    connects.awaiting.add("ledger")
    _booted(_config(_server("price"), _server("ledger", enabled=False)))

    await follow_config(_config(_server("price"), _server("ledger")))

    successor = get_global_registry()
    assert successor.awaiting_credential == {"ledger": "awaiting a credential: nobody yet"}
    assert successor.failed_builtin_remote == {}
    attempts = connects.names.count("ledger")
    await _until(lambda: connects.names.count("ledger") > attempts)
    assert "ledger" in get_global_registry().awaiting_credential

    connects.awaiting.clear()
    await _until(lambda: "ledger" in get_global_registry().connectors)

    assert get_global_registry().awaiting_credential == {}


async def test_the_same_servers_keep_the_registry(connects):
    booted = _booted(_config(_server("price"), _server("crawl", enabled=False)))

    await follow_config(_config(_server("price"), _server("crawl", enabled=False)))

    assert get_global_registry() is booted
    assert connects.names == []


async def test_no_registry_before_boot_is_left_alone(connects):
    await follow_config(_config(_server("price")))

    assert get_global_registry() is None


async def test_a_server_whose_address_changed_is_connected_under_the_new_one(connects):
    # A relayed server's grant names its address, and only a resolve rewrites
    # it; publishing a successor is what makes every workspace resolve again.
    booted = _booted(_config(_server("price"), _server("ledger")))
    moved = MCPServerConfig(
        name="ledger", transport="http", url="http://127.0.0.1:2/ledger", source="builtin"
    )

    await follow_config(_config(_server("price"), moved))

    successor = get_global_registry()
    assert successor is not booted
    assert connects.names == ["ledger"]
    assert successor.connectors["ledger"].config.url == "http://127.0.0.1:2/ledger"
    assert successor.connectors["price"] is booted.connectors["price"]


async def test_a_redeclared_server_that_is_down_keeps_no_old_snapshot(connects):
    connects.down.add("ledger")
    _booted(_config(_server("price"), _server("ledger")))
    moved = MCPServerConfig(
        name="ledger", transport="http", url="http://127.0.0.1:2/ledger", source="builtin"
    )

    await follow_config(_config(_server("price"), moved))

    assert list(get_global_registry().connectors) == ["price"]
