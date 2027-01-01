"""How an operator declares a built-in the computer never dials, and how its
headers are read from the backend's environment: only where they are sent,
only for a server the operator declared, and loudly when a variable is
missing, since a header sent with nothing in it reads as the server's refusal.
"""

from __future__ import annotations

import ipaddress
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx2
import pytest
from pydantic import ValidationError

from harness.config import ConfigRefused, plugins
from harness.config.core import MCPConfig, MCPServerConfig
from harness.config.file_utils import clear_config_cache, load_yaml_config
from harness.config.header_env import HeaderExpansionError, expand_headers
from harness.config.utils import create_mcp_config
from harness.core.mcp_registry import (
    MCPServerConnector,
    _configured_headers,
    connector_networks,
)
from src.server.services.egress.builtin_parts import CredentialKind
from src.server.services.egress.platform_accounts import disable_unreachable_platform_servers
from src.server.services.shared_workspaces.holder import withheld_from_holder
from src.utils.egress_guard import EgressBlockedError

URL = "http://10.0.0.5:9091/mcp"
SECRET = "value-never-said-4f2a"


def _section(*servers: dict, **keys) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers), **keys}


def _relayed(**overrides) -> dict:
    return {
        "name": "warehouse",
        "transport": "http",
        "url": URL,
        "headers": {"Authorization": "Bearer ${WAREHOUSE_TOKEN}"},
        "relay": True,
        **overrides,
    }


class TestDeclaring:
    def test_a_relayed_builtin_loads_relay_bound(self):
        config = create_mcp_config(_section(_relayed(), private_networks=["10.0.0.0/8"]))

        (server,) = config.servers
        assert server.relay_bound and server.auth is None
        assert config.private_networks == ["10.0.0.0/8"]

    @pytest.mark.parametrize(
        ("overrides", "said"),
        [
            ({"transport": "stdio", "url": None, "command": "srv"}, "relay needs a built-in http"),
            ({"url": None}, "relay needs a built-in http"),
            ({"auth": "data_token"}, "cannot go with auth 'data_token'"),
            ({"headers": {"Host": "elsewhere.example.com"}}, "header 'Host' is the relay's"),
            ({"headers": {"Mcp-Session-Id": "forged"}}, "header 'Mcp-Session-Id' is the relay's"),
        ],
    )
    def test_what_the_relay_cannot_honour_stops_the_load(self, overrides, said):
        with pytest.raises(ConfigRefused, match=rf"mcp\.servers\[warehouse\]: .*{said}"):
            create_mcp_config(_section(_relayed(**overrides)))

    def test_a_users_server_cannot_be_relayed(self):
        with pytest.raises(ValidationError, match="relay needs a built-in http"):
            MCPServerConfig(**_relayed(), source="user")

    def test_a_list_reaching_link_local_stops_the_load(self):
        with pytest.raises(ConfigRefused, match=r"agent_config\.yaml mcp\.private_networks: .*link-local"):
            create_mcp_config(_section(private_networks=["169.254.0.0/16"]))

    def test_a_bundle_declares_one_in_its_meta(self, monkeypatch, tmp_path):
        root = tmp_path / "bundles"
        (root / "data").mkdir(parents=True)
        (root / "data" / "plugin.json").write_text(json.dumps({
            "name": "data",
            "extensions": {"ai.langalpha": {"servers": {"warehouse": {"relay": True}}}},
        }))
        (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"warehouse": {
            "type": "streamable-http", "url": URL,
            "headers": {"Authorization": "Bearer ${WAREHOUSE_TOKEN}"},
        }}}))
        monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
        monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])
        monkeypatch.setenv("WAREHOUSE_TOKEN", SECRET)

        (server,) = create_mcp_config(_section()).servers

        assert server.relay_bound
        # The reference stays as written until a request is sent.
        assert server.headers == {"Authorization": "Bearer ${WAREHOUSE_TOKEN}"}

    def test_a_bundle_header_naming_a_renamed_setting_stops_the_load(self):
        """Kept unexpanded, a header is still read for what config load refuses."""
        from src.config.env import RenamedSettingError

        entry = {"type": "streamable-http", "url": URL,
                 "headers": {"X-Base": "${GINLIX_DATA_URL}"}}
        with pytest.raises(RenamedSettingError, match="LANGALPHA_DATA_URL"):
            plugins._server("warehouse", entry, plugins.ServerMeta(relay=True))


def test_yaml_headers_keep_their_references_while_the_rest_expands(monkeypatch, tmp_path):
    monkeypatch.setenv("WAREHOUSE_TOKEN", SECRET)
    monkeypatch.setenv("WAREHOUSE_HOST", "10.0.0.5")
    monkeypatch.delenv("APP_ENV", raising=False)
    path = tmp_path / "agent_config.yaml"
    path.write_text(
        "mcp:\n"
        "  tool_discovery_enabled: true\n"
        "  servers:\n"
        "    - name: warehouse\n"
        "      transport: http\n"
        "      url: http://${WAREHOUSE_HOST}:9091/mcp\n"
        "      relay: true\n"
        "      headers: {Authorization: 'Bearer ${WAREHOUSE_TOKEN}'}\n"
    )
    clear_config_cache()

    (server,) = load_yaml_config(str(path), use_cache=False)["mcp"]["servers"]

    assert server["url"] == URL
    assert server["headers"] == {"Authorization": "Bearer ${WAREHOUSE_TOKEN}"}
    assert SECRET not in json.dumps(load_yaml_config(str(path), use_cache=False))


class TestExpanding:
    def test_a_variable_is_read_from_the_environment(self):
        assert expand_headers("w", {"A": "Bearer ${T}", "B": "plain"}, {"T": SECRET}) == {
            "A": f"Bearer {SECRET}",
            "B": "plain",
        }

    @pytest.mark.parametrize(
        ("value", "environ", "said", "variable"),
        [
            ("Bearer ${T}", {}, r"names \$\{T\}, which is not set", "T"),
            ("Bearer ${T}", {"T": ""}, r"names \$\{T\}, which is set but empty", "T"),
            ("${T}", {"T": "a\r\nX-Injected: 1"}, r"from \$\{T\}\) to a value with leading", "T"),
            ("Bearer ${T}", {"T": "SECRETVALUE "}, r"from \$\{T\}\) to a value with leading", "T"),
            ("Bearer ${T}", {"T": "SECRET\x7fVALUE"}, r"from \$\{T\}\) to a value with leading", "T"),
            ("Bearer ${T}", {"T": "SECRÉT"}, r"outside ASCII", "T"),
            (" plain", {}, r"holds a value with leading or trailing whitespace", None),
            ("$T", {"T": SECRET}, r"is written \$T; a variable is written \$\{T\}", None),
            ("Bearer ${vault:T}", {}, r"holds '\$\{' that is not a \$\{NAME\} reference", None),
        ],
    )
    def test_what_cannot_be_sent_is_refused_by_name(self, value, environ, said, variable):
        with pytest.raises(HeaderExpansionError, match=said) as refused:
            expand_headers("warehouse", {"Authorization": value}, environ)

        assert refused.value.variable == variable
        assert "Authorization" in str(refused.value)
        message = str(refused.value)
        assert SECRET not in message and "Injected" not in message and "SECRET" not in message

    def test_a_value_spaced_inside_is_sent(self):
        assert expand_headers("w", {"A": "Bearer\t${T} x"}, {"T": "v"}) == {"A": "Bearer\tv x"}


class TestDiscovery:
    @pytest.mark.asyncio
    async def test_an_unset_variable_fails_the_server_naming_it(self, monkeypatch):
        monkeypatch.delenv("WAREHOUSE_TOKEN", raising=False)
        connector = MCPServerConnector(MCPServerConfig(**_relayed()), quiet=True)

        with pytest.raises(HeaderExpansionError):
            await connector.connect(timeout=5)

        assert "${WAREHOUSE_TOKEN}, which is not set" in connector.failure_reason
        assert connector.failure_transient is False

    def test_only_an_operator_declared_servers_headers_are_expanded(self, monkeypatch):
        monkeypatch.setenv("WAREHOUSE_TOKEN", SECRET)
        headers = {"Authorization": "Bearer ${WAREHOUSE_TOKEN}"}
        url = "https://vendor.example.com/${WAREHOUSE_TOKEN}"

        for source in ("user", "org"):
            connector = MCPServerConnector(
                MCPServerConfig(name="own", transport="http", url=url, headers=headers, source=source)
            )
            assert _configured_headers(connector.config) == headers
            assert connector._expand_url() == url

        builtin = MCPServerConnector(MCPServerConfig(**_relayed()))
        assert _configured_headers(builtin.config) == {"Authorization": f"Bearer {SECRET}"}


class TestHolder:
    KIND = CredentialKind(sets=frozenset({"authorization"}), credential_for=AsyncMock())

    @pytest.mark.parametrize(
        ("server", "kinds", "withheld"),
        [
            (_relayed(), {}, False),
            (_relayed(relay=False, auth="acme_ticket"), {"acme_ticket": KIND}, True),
            (
                _relayed(relay=False, auth="acme_ticket"),
                {"acme_ticket": CredentialKind(
                    sets=frozenset(), credential_for=AsyncMock(), per_person=False
                )},
                False,
            ),
            (_relayed(relay=False, auth="acme_ticket"), {}, True),
            (_relayed(relay=False, headers={}), {}, False),
        ],
        ids=["operator headers", "per person", "not per person", "undeclared", "not relayed"],
    )
    def test_a_shared_computer_goes_without_only_a_persons_credential(
        self, server, kinds, withheld
    ):
        with patch(
            "src.server.services.egress.builtin_parts.credential_kinds", return_value=kinds
        ):
            assert withheld_from_holder(MCPServerConfig(**server)) is withheld


def test_a_relayed_builtin_is_off_without_the_relay(caplog):
    server = MCPServerConfig(**_relayed())
    config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))

    with patch("src.config.env.EGRESS_RELAY_SECRET", ""):
        disable_unreachable_platform_servers(config)

    assert server.enabled is False
    assert "EGRESS_RELAY_SECRET is unset" in caplog.text


class TestLegacyDiscovery:
    """A built-in that did not opt into the relay sends at discovery what it
    sent before its headers were kept unexpanded, so its health does not
    change under a deployment that never asked for this."""

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("$LEGACY_KEY", SECRET),  # a whole value written $VAR
            ("Bearer ${LEGACY_UNSET}", "Bearer ${LEGACY_UNSET}"),  # unset: its own text
            ("$2a$10$abcdefghij", "$2a$10$abcdefghij"),  # a literal starting with $
            ("Bearer ${LEGACY_EMPTY}", "Bearer "),  # set but empty
        ],
        ids=["bare $VAR", "unset ${VAR}", "literal $", "empty ${VAR}"],
    )
    def test_a_builtin_not_relayed_keeps_its_grammar(self, monkeypatch, value, expected):
        monkeypatch.setenv("LEGACY_KEY", SECRET)
        monkeypatch.setenv("LEGACY_EMPTY", "")
        monkeypatch.delenv("LEGACY_UNSET", raising=False)
        server = MCPServerConfig(
            name="news", transport="http", url="https://news.example.com/mcp",
            headers={"X-Key": value},
        )

        assert _configured_headers(server) == {"X-Key": expected}


def _resolving(*addresses: str):
    import socket

    def _getaddrinfo(host, port, *args, **kwargs):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (a, port))
            for a in addresses
        ]

    return patch("socket.getaddrinfo", _getaddrinfo)


class _Dialled:
    """Every request discovery put on the wire, answered by ``answer``."""

    def __init__(self, answer):
        self.requests: list[httpx2.Request] = []
        self._answer = answer

    def transport(self, _connector=None) -> httpx2.MockTransport:
        def _handle(request: httpx2.Request) -> httpx2.Response:
            self.requests.append(request)
            return self._answer(request)

        return httpx2.MockTransport(_handle)


class TestPinnedDiscovery:
    """Discovery of a relay-bound built-in sends the credential the relay
    guards, so it dials as the relay does: pinned, no redirect, no proxy."""

    @pytest.mark.asyncio
    async def test_a_redirect_at_discovery_is_not_followed(self, monkeypatch):
        monkeypatch.setenv("K", SECRET)
        server = MCPServerConfig(**_relayed(
            url="https://warehouse.example.com/mcp", headers={"X-Api-Key": "${K}"}
        ))
        dialled = _Dialled(lambda request: httpx2.Response(
            307, headers={"location": "http://elsewhere.example.com/latest/meta-data"}
        ))
        monkeypatch.setattr(MCPServerConnector, "_dial_transport", lambda _self: dialled.transport())
        connector = MCPServerConnector(server, quiet=True)

        with _resolving("93.184.216.34"), pytest.raises(Exception):
            await connector.connect(timeout=5)

        assert dialled.requests
        for request in dialled.requests:
            assert request.url.host == "93.184.216.34"
            assert request.headers["host"] == "warehouse.example.com"
            assert request.extensions["sni_hostname"] == "warehouse.example.com"
        assert "redirect" in connector.failure_reason

    @pytest.mark.asyncio
    @pytest.mark.parametrize("address", ["169.254.169.254", "10.0.0.9", "127.0.0.1"])
    async def test_an_address_off_the_list_fails_discovery_without_a_dial(
        self, monkeypatch, address
    ):
        monkeypatch.setenv("WAREHOUSE_TOKEN", SECRET)
        server = MCPServerConfig(**_relayed(url="https://warehouse.example.com/mcp"))
        dialled = _Dialled(lambda request: httpx2.Response(200))
        monkeypatch.setattr(MCPServerConnector, "_dial_transport", lambda _self: dialled.transport())
        # The operator lists a network, but not the one the name now answers.
        networks = (ipaddress.ip_network("192.168.0.0/16"),)
        connector = MCPServerConnector(server, quiet=True, networks=networks)

        with _resolving(address), pytest.raises(EgressBlockedError):
            await connector.connect(timeout=5)

        assert dialled.requests == []
        assert connector.failure_reason.startswith("address refused")
        assert connector.failure_transient is False

    def test_the_list_reaches_only_a_relayed_server(self):
        config = SimpleNamespace(mcp=MCPConfig(private_networks=["10.0.0.0/8"]))
        relayed = MCPServerConfig(**_relayed())
        kind_only = MCPServerConfig(**_relayed(relay=False, auth="acme_ticket"))

        assert connector_networks(config, relayed) == (ipaddress.ip_network("10.0.0.0/8"),)
        assert connector_networks(config, kind_only) == ()

    @pytest.mark.asyncio
    async def test_firecrawls_discovery_request_is_what_it_was(self, monkeypatch):
        # With the shared key unset, as .env.example ships it, the listing is
        # asked with the reference's own text, which Firecrawl answers with
        # some of its tools.
        monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
        server = MCPServerConfig(
            name="firecrawl", transport="http", url="https://mcp.firecrawl.dev/v2/mcp",
            headers={"Authorization": "Bearer ${FIRECRAWL_API_KEY}"},
            auth="firecrawl_account",
        )
        dialled = _Dialled(lambda request: httpx2.Response(401))
        monkeypatch.setattr(MCPServerConnector, "_dial_transport", lambda _self: dialled.transport())
        connector = MCPServerConnector(server, quiet=True)

        with _resolving("93.184.216.34"), pytest.raises(Exception):
            await connector.connect(timeout=5)

        assert dialled.requests[0].headers["authorization"] == "Bearer ${FIRECRAWL_API_KEY}"
        assert dialled.requests[0].headers["host"] == "mcp.firecrawl.dev"


def test_a_protocol_error_is_named_by_type_alone():
    from harness.core.mcp_diagnostics import classify_remote_failure, loggable

    error = httpx2.LocalProtocolError("Illegal header value b'Bearer SECRETVALUE '")
    wrapped = ExceptionGroup("unhandled errors in a TaskGroup", [RuntimeError("x")])
    wrapped.__cause__ = error

    for e in (error, wrapped):
        reason, transient = classify_remote_failure(e, None)
        assert "SECRETVALUE" not in reason and "LocalProtocolError" in reason
        assert transient is False
    assert loggable(error) == "LocalProtocolError"
