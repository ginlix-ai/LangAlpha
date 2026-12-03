"""A built-in remote server still down after boot heals in the background.

The worker keeps retrying it, and once it answers publishes a successor of the
global registry with its tools and without its failure, which is what turns
the health check back to 200. Shutdown cancels the retry without leaving a
connection task behind.
"""

import asyncio
from types import SimpleNamespace

import pytest

import harness.core.mcp_registry as mcp_registry
from harness.config.core import MCPServerConfig
from harness.core.mcp_registry import (
    MCPRegistry,
    MCPServerConnector,
    get_global_registry,
    reconnect_builtin_remote,
    set_global_registry,
)
from harness.core.mcp_schema import MCPToolInfo
from src.server.app.utilities import health_check

pytestmark = pytest.mark.asyncio

_DOWN = ("server unavailable (HTTP 503)", True)
#: What an attempt reports while the kind has nothing to lend.
_PENDING = "pending"
#: What an attempt reports when the vendor refused the credential it lent.
_LENT_REFUSED = "lent refused"


@pytest.fixture
def scripted(monkeypatch):
    """Each reconnect attempt takes the next scripted outcome for its server."""
    monkeypatch.setattr(mcp_registry, "HEAL_INITIAL_DELAY_S", 0.0)
    monkeypatch.setattr(mcp_registry, "_GLOBAL_REGISTRY", None)
    scripts: dict[str, list] = {}

    async def fake_connect(self, timeout=None):
        outcome = scripts[self.config.name].pop(0)
        if outcome in (_PENDING, _LENT_REFUSED):
            self.credential_pending = True
            self.failure_reason, self.failure_transient = (
                "awaiting a credential: nobody yet"
                if outcome == _PENDING
                else "the credential lent to list its tools was refused (HTTP 401)"
            ), False
            self._connection_error = RuntimeError(self.failure_reason)
            raise self._connection_error
        if outcome is None:
            self.tools = [
                MCPToolInfo(
                    name="get",
                    description="",
                    input_schema={},
                    server_name=self.config.name,
                )
            ]
            return
        self.failure_reason, self.failure_transient = outcome
        self._connection_error = RuntimeError(outcome[0])
        raise self._connection_error

    async def fake_exit(self, *exc):
        self.session = None

    monkeypatch.setattr(MCPServerConnector, "connect", fake_connect)
    monkeypatch.setattr(MCPServerConnector, "__aexit__", fake_exit)
    return scripts


def _http(name: str) -> MCPServerConfig:
    return MCPServerConfig(
        name=name, transport="http", url=f"http://127.0.0.1:1/{name}", source="builtin"
    )


def _booted(
    servers: list[MCPServerConfig], failed: list[str], awaiting: tuple[str, ...] = ()
) -> MCPRegistry:
    """A frozen registry as boot leaves it: the failed servers dropped and
    recorded, and those awaiting a credential apart from them."""
    registry = MCPRegistry(SimpleNamespace(mcp=SimpleNamespace(servers=servers)))
    for server in servers:
        if server.name in failed:
            registry.failed_builtin_remote[server.name] = _DOWN[0]
        elif server.name in awaiting:
            registry.awaiting_credential[server.name] = "awaiting a credential: nobody yet"
        else:
            registry.connectors[server.name] = MCPServerConnector(server)
    registry._frozen = True
    set_global_registry(registry)
    return registry


async def test_failed_servers_heal_and_leave_failed_builtin_remote(scripted):
    scripted["fundamentals"] = [_DOWN, None]
    scripted["price_data"] = [_DOWN, _DOWN, _DOWN, None]
    booted = _booted(
        [_http("price_data"), _http("yfinance"), _http("fundamentals")],
        ["price_data", "fundamentals"],
    )
    assert (await health_check()).status_code == 503

    await reconnect_builtin_remote()

    healed = get_global_registry()
    assert healed is not booted
    assert healed.frozen
    assert healed.failed_builtin_remote == {}
    # Config order, which the prompt summary and wrappers are rendered in.
    assert list(healed.connectors) == ["price_data", "yfinance", "fundamentals"]
    assert [t.name for t in healed.get_all_tools()["price_data"]] == ["get"]
    assert (await health_check())["status"] == "healthy"
    # What a session or tool view already holds is left as it was.
    assert list(booted.connectors) == ["yfinance"]
    assert set(booted.failed_builtin_remote) == {"price_data", "fundamentals"}


async def test_a_server_still_down_keeps_the_check_failing(scripted, monkeypatch):
    monkeypatch.setattr(mcp_registry, "HEAL_MAX_DELAY_S", 0.0)
    scripted["fundamentals"] = [None]
    scripted["options"] = [_DOWN] * 50
    _booted([_http("fundamentals"), _http("options")], ["fundamentals", "options"])
    task = asyncio.create_task(reconnect_builtin_remote())

    while "fundamentals" in get_global_registry().failed_builtin_remote:
        await asyncio.sleep(0)

    response = await health_check()
    assert response.status_code == 503
    assert '"failed_servers":["options"]' in response.body.decode()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_shutdown_cancels_an_attempt_in_flight(monkeypatch):
    """Cancelling mid-attempt tears the connection task down with it."""
    monkeypatch.setattr(mcp_registry, "HEAL_INITIAL_DELAY_S", 0.0)
    monkeypatch.setattr(mcp_registry, "_GLOBAL_REGISTRY", None)
    attempts: list[MCPServerConnector] = []
    in_flight = asyncio.Event()

    async def hang(self):
        attempts.append(self)
        in_flight.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(MCPServerConnector, "_run_connection", hang)
    _booted([_http("macro")], ["macro"])
    task = asyncio.create_task(reconnect_builtin_remote())
    await in_flight.wait()

    task.cancel()
    await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), timeout=1)

    assert task.cancelled()
    assert attempts[0]._connection_task.done()
    assert "macro" in get_global_registry().failed_builtin_remote


async def test_a_pending_server_heals_once_a_credential_exists(scripted, monkeypatch):
    """No restart: the worker's own heal tries it again, at the slowest pace,
    and reads the credential where the application keeps it, which is how
    every worker comes to it at its own next attempt."""
    slowest = []
    real_sleep = asyncio.sleep

    async def _sleep(delay):
        slowest.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(mcp_registry.asyncio, "sleep", _sleep)
    scripted["ledger"] = [_PENDING, _PENDING, None]
    _booted([_http("market"), _http("ledger")], [], awaiting=("ledger",))
    assert (await health_check())["mcp"]["status"] == "awaiting_credential"

    await reconnect_builtin_remote()

    healed = get_global_registry()
    assert healed.awaiting_credential == {}
    assert [t.name for t in healed.get_all_tools()["ledger"]] == ["get"]
    assert "mcp" not in await health_check()
    # Every wait is the slowest interval, jittered.
    lowest = mcp_registry.HEAL_MAX_DELAY_S * (1 - mcp_registry.HEAL_JITTER)
    assert len(slowest) == 3 and all(delay >= lowest for delay in slowest)


async def test_a_pending_server_whose_lent_credential_is_refused_stays_awaiting(
    scripted, monkeypatch
):
    monkeypatch.setattr(mcp_registry, "HEAL_MAX_DELAY_S", 0.0)
    scripted["ledger"] = [_LENT_REFUSED] * 3 + [None]
    _booted([_http("market"), _http("ledger")], [], awaiting=("ledger",))

    task = asyncio.create_task(reconnect_builtin_remote())
    while len(scripted["ledger"]) > 1:
        await asyncio.sleep(0)
        assert "ledger" not in get_global_registry().failed_builtin_remote
    assert "ledger" in get_global_registry().awaiting_credential
    assert (await health_check())["mcp"]["status"] == "awaiting_credential"

    await task

    assert "ledger" in get_global_registry().connectors
    assert get_global_registry().awaiting_credential == {}


async def test_a_pending_server_that_fails_otherwise_is_failed(scripted, monkeypatch):
    monkeypatch.setattr(mcp_registry, "HEAL_MAX_DELAY_S", 0.0)
    scripted["ledger"] = [_DOWN] + [_DOWN] * 50
    _booted([_http("ledger")], [], awaiting=("ledger",))
    assert isinstance(await health_check(), dict)
    task = asyncio.create_task(reconnect_builtin_remote())

    while "ledger" not in get_global_registry().failed_builtin_remote:
        await asyncio.sleep(0)

    assert get_global_registry().awaiting_credential == {}
    assert (await health_check()).status_code == 503
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_a_server_redeclared_while_down_heals_under_its_new_declaration(scripted):
    """A save that moves a server still down keeps it failed under the new
    config; the heal connects to where it is declared now, not where boot
    found it."""
    scripted["market"] = [None]
    booted = _booted([_http("market")], ["market"])
    moved = _http("market").model_copy(update={"url": "http://127.0.0.1:2/market"})
    redeclared = MCPRegistry(SimpleNamespace(mcp=SimpleNamespace(servers=[moved])))
    redeclared.failed_builtin_remote = dict(booted.failed_builtin_remote)
    redeclared._frozen = True
    task = asyncio.create_task(reconnect_builtin_remote())
    await asyncio.sleep(0)
    set_global_registry(redeclared)

    await task

    assert get_global_registry().connectors["market"].config.url == "http://127.0.0.1:2/market"
