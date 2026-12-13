"""A built-in http server the backend reaches at an address of its own.

``backend_url`` is what this process dials, with the configured headers;
computers keep ``url``, and nothing they are handed, nor any hash that decides
what they rebuild, carries it. Only a server the operator declared, and one
the relay does not dial, may name one.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import httpx2
import pytest
from pydantic import BaseModel, ValidationError
from structlog.testing import capture_logs

from harness.config import ConfigRefused, plugins
from harness.config.core import MCPConfig, MCPServerConfig
from harness.config.file_utils import clear_config_cache, load_yaml_config
from harness.config.utils import create_mcp_config
from harness.core import mcp_registry
from harness.core.mcp_registry import MCPRegistry, MCPServerConnector
from harness.core.mcp_sanitize import discovery_affecting_payload
from harness.core.tool_generator import ToolFunctionGenerator

PUBLIC = "https://example.com/mcp/x/"
PRIVATE = "http://127.0.0.1:8005/mcp/x/"
SECRET = "deployment-key-never-said-7c1e"
SUFFIX = "(dialled at backend_url; computers dial url)"


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": "research",
        "transport": "http",
        "url": PUBLIC,
        "headers": {"Authorization": "Bearer ${RESEARCH_KEY}"},
        **overrides,
    }
    return MCPServerConfig(**fields)


def _section(*servers: dict) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers)}


class _Wire:
    """An MCP server answering over a mock transport, keeping every request."""

    def __init__(self, status: int | None = None):
        self.requests: list[httpx2.Request] = []
        self._status = status

    def _answer(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        if self._status is not None:
            return httpx2.Response(self._status)
        if request.method != "POST":
            return httpx2.Response(405)
        message = json.loads(request.content)
        method, mid = message.get("method"), message.get("id")
        if method == "server/discover":
            return httpx2.Response(400, text="unknown method")
        if mid is None:
            return httpx2.Response(202)
        if method == "initialize":
            result = {
                "protocolVersion": message["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "research", "version": "1"},
            }
        elif method == "tools/list":
            result = {"tools": [{"name": "lookup", "inputSchema": {"type": "object"}}]}
        else:
            return httpx2.Response(400)
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": mid, "result": result})

    def install(self, monkeypatch) -> _Wire:
        _wire(monkeypatch, self._answer)
        return self


def _wire(monkeypatch, answer) -> None:
    """``answer`` behind both clients: the SDK's (following redirects as the
    SDK's does), which a server without a backend_url dials through, and the
    transport under the client this process builds itself for one with it,
    which stays as built."""
    monkeypatch.setattr(
        mcp_registry,
        "create_mcp_http_client",
        lambda headers=None, timeout=None, auth=None: httpx2.AsyncClient(
            transport=httpx2.MockTransport(answer), headers=headers, follow_redirects=True
        ),
    )
    monkeypatch.setattr(
        MCPServerConnector, "_dial_transport", lambda _self: httpx2.MockTransport(answer)
    )


class TestDeclaring:
    def test_absent_dials_the_url_as_before(self):
        for server in (_server(), _server(backend_url=None)):
            connector = MCPServerConnector(server)
            assert connector.backend_url is None
            assert connector._expand_url() == PUBLIC

    def test_the_key_left_out_of_yaml_dials_the_url(self):
        (server,) = create_mcp_config(_section({
            "name": "research", "transport": "http", "url": PUBLIC,
        })).servers
        assert server.backend_url is None
        assert MCPServerConnector(server)._expand_url() == PUBLIC

    @pytest.mark.parametrize("written", [None, "", "   "])
    def test_the_key_written_blank_stops_the_load(self, written):
        entry = {"name": "research", "transport": "http", "url": PUBLIC, "backend_url": written}
        with pytest.raises(
            ConfigRefused,
            match=r"mcp\.servers\[research\]\.backend_url is empty; an empty value would dial url",
        ):
            create_mcp_config(_section(entry))

    @pytest.mark.parametrize("written", ["", "  "])
    def test_the_model_refuses_blank_too(self, written):
        with pytest.raises(ValidationError, match="backend_url is empty, which would dial url"):
            _server(backend_url=written)

    @pytest.mark.parametrize(
        ("written", "said"),
        [
            ("http://[::1/mcp/", "is not a URL"),
            ("http://[mcp-backend]:8005/", "is not a URL"),
            ("http://127.0.0.1:port/", "is not a URL"),
            ("http://127.0.0.1:99999/", "is not a URL"),
            # The client's own parser refuses these, where urlsplit does not.
            ("http://127.0.0.999:8005/mcp/", "is not a URL"),
            ("127.0.0.1:8005/mcp/", "needs an http or https URL with a host"),
            ("ftp://127.0.0.1/mcp/", "needs an http or https URL with a host"),
            ("http:///mcp/", "needs an http or https URL with a host"),
            ("http://ops:pw@127.0.0.1:8005/mcp/", "carries credentials; send them in headers"),
            ("http://ops@127.0.0.1:8005/mcp/", "carries credentials"),
            # A variable left unexpanded elsewhere does not hide the userinfo.
            ("http://ops:pw@127.0.0.1:8005/mcp/${UNSET}", "carries credentials"),
            ("http://ops@${RESEARCH_HOST}:8005/mcp/", "carries credentials"),
            # urlsplit would drop these and parse the rest; the client refuses them.
            ("http://127.0.0.1:8005/mcp/\n", "holds a space or a control character"),
            ("http://127.0.0.1:8005/m\tcp/", "holds a space or a control character"),
            ("http://127.0.0.1:8005/mcp /x/", "holds a space or a control character"),
        ],
    )
    def test_a_backend_url_that_is_no_address_stops_the_load(self, written, said):
        entry = {"name": "research", "transport": "http", "url": PUBLIC, "backend_url": written}
        with pytest.raises(ConfigRefused, match=rf"mcp\.servers\[research\]: .*'research': backend_url {said}"):
            create_mcp_config(_section(entry))

    def test_one_still_holding_a_variable_is_left_to_the_dial(self):
        server = _server(backend_url="http://[${RESEARCH_HOST}]:8005/mcp/x/")
        assert MCPServerConnector(server).backend_url == server.backend_url

    def test_an_operator_overrides_a_bundled_server_with_one(self, monkeypatch, tmp_path):
        root = tmp_path / "bundles"
        (root / "research").mkdir(parents=True)
        (root / "research" / "plugin.json").write_text(json.dumps({"name": "research"}))
        (root / "research" / "mcp.json").write_text(json.dumps({"mcpServers": {"research": {
            "type": "streamable-http", "url": PUBLIC,
            "headers": {"Authorization": "Bearer ${RESEARCH_KEY}"},
        }}}))
        monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
        monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])

        (server,) = create_mcp_config(_section({"name": "research", "backend_url": PRIVATE})).servers

        assert (server.url, server.backend_url) == (PUBLIC, PRIVATE)
        assert server.headers == {"Authorization": "Bearer ${RESEARCH_KEY}"}
        assert MCPServerConnector(server)._expand_url() == PRIVATE

    def test_an_operator_declares_one_in_yaml(self):
        config = create_mcp_config(_section({
            "name": "research", "transport": "http", "url": PUBLIC, "backend_url": PRIVATE,
        }))

        (server,) = config.servers
        assert (server.url, server.backend_url) == (PUBLIC, PRIVATE)
        assert MCPServerConnector(server)._expand_url() == PRIVATE

    def test_a_computer_authenticating_with_its_data_token_may_have_one(self):
        server = _server(auth="data_token", backend_url=PRIVATE)
        assert MCPServerConnector(server).backend_url == PRIVATE

    @pytest.mark.parametrize(
        ("overrides", "said"),
        [
            ({"relay": True}, "backend_url cannot go with relay: the relay dials"),
            ({"auth": "acme_ticket"}, "backend_url cannot go with auth 'acme_ticket'"),
            ({"transport": "sse"}, "backend_url needs a built-in http server"),
            ({"transport": "stdio", "url": None, "command": "srv"}, "backend_url needs a built-in http"),
        ],
    )
    def test_what_it_cannot_go_with_stops_the_load_naming_both(self, overrides, said):
        entry = {
            "name": "research", "transport": "http", "url": PUBLIC,
            "backend_url": PRIVATE, **overrides,
        }
        with pytest.raises(ConfigRefused, match=rf"mcp\.servers\[research\]: .*{said}"):
            create_mcp_config(_section(entry))

    @pytest.mark.parametrize("source", ["user", "org"])
    def test_a_server_the_operator_did_not_declare_cannot_have_one(self, source):
        with pytest.raises(ValidationError, match="backend_url needs a built-in http server"):
            _server(source=source, backend_url=PRIVATE, headers={})


class TestExpanding:
    """``${VAR}`` in backend_url expands at config load exactly as in url."""

    @staticmethod
    def _load(monkeypatch, tmp_path) -> dict:
        monkeypatch.delenv("APP_ENV", raising=False)
        path = tmp_path / "agent_config.yaml"
        path.write_text(
            "mcp:\n"
            "  tool_discovery_enabled: true\n"
            "  servers:\n"
            "    - name: research\n"
            "      transport: http\n"
            "      url: https://${RESEARCH_PUBLIC_HOST}/mcp/x/\n"
            "      backend_url: http://${RESEARCH_PRIVATE_HOST}:8005/mcp/x/\n"
        )
        clear_config_cache()
        (server,) = load_yaml_config(str(path), use_cache=False)["mcp"]["servers"]
        return server

    def test_a_set_variable_is_read_from_the_environment(self, monkeypatch, tmp_path):
        monkeypatch.setenv("RESEARCH_PUBLIC_HOST", "example.com")
        monkeypatch.setenv("RESEARCH_PRIVATE_HOST", "127.0.0.1")

        server = self._load(monkeypatch, tmp_path)

        assert (server["url"], server["backend_url"]) == (PUBLIC, PRIVATE)

    def test_an_unset_variable_stays_as_written_and_is_warned_about_as_in_url(
        self, monkeypatch, tmp_path
    ):
        monkeypatch.delenv("RESEARCH_PUBLIC_HOST", raising=False)
        monkeypatch.delenv("RESEARCH_PRIVATE_HOST", raising=False)

        server = self._load(monkeypatch, tmp_path)

        assert server["url"] == "https://${RESEARCH_PUBLIC_HOST}/mcp/x/"
        assert server["backend_url"] == "http://${RESEARCH_PRIVATE_HOST}:8005/mcp/x/"
        connector = MCPServerConnector(MCPServerConfig(**server))
        with capture_logs() as logs:
            assert connector._expand_url() == server["backend_url"]
        (warning,) = [e for e in logs if "unexpanded" in e["event"]]
        assert warning["setting"] == "backend_url"
        assert warning["variables"] == ["RESEARCH_PRIVATE_HOST"]

    def test_a_variable_set_to_nothing_stops_the_load(self, monkeypatch, tmp_path):
        monkeypatch.delenv("APP_ENV", raising=False)
        monkeypatch.setenv("RESEARCH_BACKEND", "")
        path = tmp_path / "agent_config.yaml"
        path.write_text(
            "mcp:\n"
            "  tool_discovery_enabled: true\n"
            "  servers:\n"
            "    - name: research\n"
            "      transport: http\n"
            f"      url: {PUBLIC}\n"
            "      backend_url: ${RESEARCH_BACKEND}\n"
        )
        clear_config_cache()
        section = load_yaml_config(str(path), use_cache=False)["mcp"]

        with pytest.raises(ConfigRefused, match=r"backend_url is empty; an empty value would dial url"):
            create_mcp_config(section)


class TestDialling:
    @pytest.mark.asyncio
    async def test_the_backend_dials_its_address_with_the_configured_headers(self, monkeypatch):
        monkeypatch.setenv("RESEARCH_KEY", SECRET)
        wire = _Wire().install(monkeypatch)
        connector = MCPServerConnector(_server(backend_url=PRIVATE), quiet=True)

        await connector.connect(timeout=5)
        try:
            assert [t.name for t in connector.tools] == ["lookup"]
        finally:
            await connector.__aexit__(None, None, None)

        assert wire.requests
        for request in wire.requests:
            assert str(request.url) == PRIVATE
            assert request.headers["host"] == "127.0.0.1:8005"
            assert request.headers["authorization"] == f"Bearer {SECRET}"

    @pytest.mark.asyncio
    async def test_without_one_the_backend_dials_the_url(self, monkeypatch):
        monkeypatch.setenv("RESEARCH_KEY", SECRET)
        wire = _Wire().install(monkeypatch)
        connector = MCPServerConnector(_server(), quiet=True)

        await connector.connect(timeout=5)
        await connector.__aexit__(None, None, None)

        assert {str(r.url) for r in wire.requests} == {PUBLIC}
        assert wire.requests[0].headers["authorization"] == f"Bearer {SECRET}"

    @pytest.mark.asyncio
    async def test_a_failure_names_the_backend_url(self, monkeypatch):
        _Wire(status=503).install(monkeypatch)
        connector = MCPServerConnector(_server(backend_url=PRIVATE), quiet=True)

        with pytest.raises(Exception):
            await connector.connect(timeout=5)

        assert "HTTP 503" in connector.failure_reason
        assert connector.failure_reason.endswith(SUFFIX)

    @pytest.mark.asyncio
    async def test_an_unreachable_address_is_named_as_the_url_is(self, monkeypatch):
        # The reason repeats a transport error's own text, for url as for
        # backend_url; httpcore's says the errno, not the address, but one
        # that names it is passed on as it always was.
        def refuse(request: httpx2.Request) -> httpx2.Response:
            raise httpx2.ConnectError(f"cannot reach {request.url.host}", request=request)

        _wire(monkeypatch, refuse)
        reasons = {}
        for name, server in (("url", _server()), ("backend_url", _server(backend_url=PRIVATE))):
            connector = MCPServerConnector(server, quiet=True)
            with pytest.raises(Exception):
                await connector.connect(timeout=5)
            reasons[name] = connector.failure_reason

        assert reasons["url"] == "server unreachable (ConnectError: cannot reach example.com)"
        assert reasons["backend_url"] == (
            f"server unreachable (ConnectError: cannot reach 127.0.0.1) {SUFFIX}"
        )

    @pytest.mark.asyncio
    async def test_a_redirect_is_not_followed_and_names_the_backend_url(self, monkeypatch):
        monkeypatch.setenv("RESEARCH_KEY", SECRET)
        wire = _Wire()
        wire._answer = lambda request: (
            wire.requests.append(request)
            or httpx2.Response(307, headers={"location": "http://elsewhere.example.com/mcp"})
        )
        _wire(monkeypatch, wire._answer)
        connector = MCPServerConnector(_server(backend_url=PRIVATE), quiet=True)

        with pytest.raises(Exception):
            await connector.connect(timeout=5)

        assert wire.requests
        assert {r.url.host for r in wire.requests} == {"127.0.0.1"}
        assert "redirect (HTTP 307)" in connector.failure_reason
        assert connector.failure_reason.endswith(SUFFIX)

    def test_its_client_takes_no_proxy_and_follows_no_redirect(self, monkeypatch):
        # The real client and transport, with a proxy in the environment that
        # does not exempt the address.
        monkeypatch.setenv("HTTP_PROXY", "http://proxy.example.com:3128")
        monkeypatch.setenv("http_proxy", "http://proxy.example.com:3128")
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("no_proxy", raising=False)

        def proxy_of(client: httpx2.AsyncClient):
            transport = client._transport_for_url(httpx2.URL(PRIVATE))
            return getattr(getattr(transport, "_pool", None), "_proxy_url", None)

        own = MCPServerConnector(_server(backend_url=PRIVATE))._http_client(headers={"A": "b"})
        assert (own.trust_env, own.follow_redirects) == (False, False)
        assert proxy_of(own) is None
        # A server without one keeps the SDK's client, environment and all.
        sdk = MCPServerConnector(_server())._http_client(headers={"A": "b"})
        assert (sdk.trust_env, sdk.follow_redirects) == (True, True)
        assert proxy_of(sdk) is not None

    @pytest.mark.asyncio
    async def test_a_failure_at_the_url_says_nothing_of_it(self, monkeypatch):
        _Wire(status=503).install(monkeypatch)
        connector = MCPServerConnector(_server(), quiet=True)

        with pytest.raises(Exception):
            await connector.connect(timeout=5)

        assert "backend_url" not in connector.failure_reason

    @pytest.mark.asyncio
    async def test_no_answer_in_time_names_the_backend_url(self, monkeypatch):
        async def _hang(request: httpx2.Request) -> httpx2.Response:
            await asyncio.sleep(30)
            return httpx2.Response(200)

        _wire(monkeypatch, _hang)
        connector = MCPServerConnector(_server(backend_url=PRIVATE), quiet=True)
        monkeypatch.setattr(MCPServerConnector, "ABANDON_GRACE_S", 0.1)

        with pytest.raises(TimeoutError):
            await connector.connect(timeout=0.2)

        assert connector.failure_reason == f"server did not answer within 0.2s {SUFFIX}"


class _Config(BaseModel):
    mcp: MCPConfig


class TestMalformed:
    """One that reaches the connector anyway (built without validation, or a
    variable left unexpanded) fails its own server, never the registry."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "written",
        ["http://[::1/mcp/", "http://[mcp-backend]:8005/", "http://[${RESEARCH_HOST}]:8005/"],
    )
    async def test_it_fails_only_its_server(self, monkeypatch, written):
        monkeypatch.setattr(mcp_registry, "_said_backend_url", {})
        _Wire().install(monkeypatch)
        bad = MCPServerConfig.model_construct(
            name="research", transport="http", url=PUBLIC, backend_url=written
        )
        registry = MCPRegistry(_Config(mcp=MCPConfig.model_construct(
            servers=[bad, _server(name="other", headers={})]
        )))

        await registry.connect_all()

        assert list(registry.connectors) == ["other"]
        assert [t.name for t in registry.connectors["other"].tools] == ["lookup"]
        await registry.disconnect_all()

    def test_its_log_line_never_raises(self):
        for written in ("http://[::1/mcp/", "http://[mcp-backend]:8005/", "http://h:port/"):
            assert set(mcp_registry._where(written)) == {"scheme", "host", "port"}


class TestOperatorOnly:
    """Config load refuses it on any other server; one that carries it past
    the model (a copy, which skips validation) is dialled at its url, and the
    guard says so."""

    @pytest.mark.parametrize(
        "update",
        [
            {"source": "user"}, {"source": "org"}, {"relay": True}, {"auth": "acme_ticket"},
            {"transport": "sse"}, {"transport": "stdio", "command": "srv"}, {"url": None},
        ],
    )
    def test_it_is_ignored_with_a_guard_line(self, monkeypatch, update):
        said = []
        monkeypatch.setattr(
            mcp_registry, "refused", lambda _logger, guard, message, *args, **kw: said.append(
                (guard, message % args)
            ),
        )
        carried = _server(backend_url=PRIVATE).model_copy(update=update)

        connector = MCPServerConnector(carried)

        assert connector.backend_url is None
        assert connector._expand_url() == carried.url
        ((guard, message),) = said
        assert guard == "mcp.backend_url"
        assert "'research'" in message and PRIVATE not in message

    def test_the_guard_line_is_written_on_the_modules_logger(self):
        carried = _server(backend_url=PRIVATE).model_copy(update={"source": "user"})

        with capture_logs() as logs:
            MCPServerConnector(carried)

        (line,) = [e for e in logs if e["event"].startswith("[guard:mcp.backend_url]")]
        assert line["log_level"] == "warning"
        assert PRIVATE not in json.dumps(line, default=str)


class TestStartLog:
    @pytest.mark.asyncio
    async def test_said_once_per_process_at_info_without_path_or_query(self, monkeypatch):
        address = "http://127.0.0.1:8005/mcp/k-never-said/?token=q-never-said"
        monkeypatch.setattr(mcp_registry, "_said_backend_url", {})

        async def _connected(self, timeout=None):
            self.tools = []

        monkeypatch.setattr(MCPServerConnector, "connect", _connected)
        monkeypatch.setattr(MCPServerConnector, "__aenter__", lambda self: _connected(self))

        def config(backend_url):
            return _Config(mcp=MCPConfig(servers=[
                _server(backend_url=backend_url), _server(name="plain"),
            ]))

        with capture_logs() as logs:
            # Boot, then a session's own registry and a reload, at one address.
            for _ in range(3):
                await MCPRegistry(config(address)).connect_all()
        said = [e for e in logs if "backend_url" in e["event"]]
        (line,) = said
        assert line["log_level"] == "info"
        assert (line["server"], line["scheme"], line["host"], line["port"]) == (
            "research", "http", "127.0.0.1", 8005,
        )
        assert "never-said" not in json.dumps(said, default=str)

        with capture_logs() as logs:
            await MCPRegistry(config("http://10.0.0.7:8005/mcp/x/")).connect_all()
        (moved,) = [e for e in logs if "backend_url" in e["event"]]
        assert moved["host"] == "10.0.0.7"


class TestComputersNeverSeeIt:
    """What a computer is handed, what clients are shown, and every hash
    that decides whether a computer rebuilds or resyncs, are the same with or
    without it."""

    def test_the_client_config_carries_the_url_alone(self, tmp_path):
        gen = ToolFunctionGenerator()
        plain = gen.generate_client_config([_server()], working_dir=str(tmp_path))
        with_it = gen.generate_client_config(
            [_server(backend_url=PRIVATE)], working_dir=str(tmp_path)
        )

        assert with_it == plain
        assert with_it["servers"]["research"]["url"] == PUBLIC
        assert "8005" not in json.dumps(with_it)
        code = gen.generate_mcp_client_code(
            [_server(backend_url=PRIVATE)], working_dir=str(tmp_path)
        )
        assert "127.0.0.1:8005" not in code and "backend_url" not in code

    def test_the_hashes_a_computer_follows_do_not_move(self):
        from harness.core.sandbox.assets import _compute_builtin_remote_config_hash

        def remote_hash(server):
            return _compute_builtin_remote_config_hash(
                SimpleNamespace(_builtin_servers=lambda: [server])
            )

        plain, with_it = _server(), _server(backend_url=PRIVATE)
        assert remote_hash(with_it) == remote_hash(plain)
        assert discovery_affecting_payload(
            with_it, include_identity=True
        ) == discovery_affecting_payload(plain, include_identity=True)

    @pytest.mark.asyncio
    async def test_the_manifest_a_computer_syncs_by_does_not_move(self):
        from unittest.mock import MagicMock

        from tests.unit.core.sandbox.test_mcp_per_workspace_sync import (
            _make_config,
            _make_sandbox,
        )

        async def manifest(**fields):
            sandbox = _make_sandbox(_make_config(servers=[_server(auth="data_token", **fields)]))
            sandbox.mcp_registry = MagicMock()
            sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
            return await sandbox._compute_sandbox_manifest()

        plain = await manifest()
        assert "builtin_remote_config" in plain["modules"]["tool_modules"]["source_versions"]
        assert await manifest(backend_url=PRIVATE) == plain
        assert await manifest(backend_url="http://10.0.0.7:9000/other/") == plain
        # The same place does move for the url computers dial.
        assert await manifest(url="https://example.org/mcp/x/") != plain

    def test_the_workspace_server_list_shows_the_url(self):
        from src.server.app.mcp_servers import _effective_server
        from src.server.services.mcp_config import Origin, ResolvedServer, State

        def row(server):
            entry = ResolvedServer(config=server, origin=Origin.BUILTIN, state=State.ACTIVE)
            return _effective_server(entry, status="connected", config_version=1).model_dump()

        shown = row(_server(backend_url=PRIVATE))
        assert shown == row(_server())
        assert shown["url"] == PUBLIC
        assert "8005" not in json.dumps(shown, default=str)
