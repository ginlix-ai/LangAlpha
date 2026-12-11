"""An MCP config names only the keys this build reads and the credential
kinds its parts declare. A key or word it does not know would otherwise be
dropped without a word, and the server would run without what the operator
asked for while looking configured.
"""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from harness.agent.host import Host
from harness.config import ConfigRefused, plugins
from harness.config.core import MCPServerConfig
from harness.config.utils import create_mcp_config
from src.packs import Pack, PackError, ServerPart
from src.server.services.egress import builtin_parts, credentials
from src.server.services.egress.builtin_parts import Caller, Credential, CredentialKind
from src.server.services.egress.platform_accounts import (
    PlatformServer,
    disable_unreachable_platform_servers,
)

#: Read before the config tests' fixture points the bundles at nothing.
SHIPPED_BUNDLES = plugins.BUNDLES_DIR, plugins.bundle_folders

URL = "https://vendor.example.com/mcp"
HTTP = {"transport": "http", "url": URL}
KIND = CredentialKind(sets=frozenset({"authorization"}), credential_for=AsyncMock())


def _section(*servers: dict, **keys) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers), **keys}


def _declaring(name: str, *words: str, kind: CredentialKind = KIND) -> Pack:
    return Pack(
        name=name, server=ServerPart(credential_kinds=lambda: dict.fromkeys(words, kind))
    )


def test_an_unknown_server_key_stops_the_load_naming_it():
    with pytest.raises(ConfigRefused, match=r"mcp\.servers\[warehouse\]\.relayed is not a key"):
        create_mcp_config(_section({"name": "warehouse", **HTTP, "relayed": True}))


def test_an_unknown_mcp_key_stops_the_load_naming_it():
    with pytest.raises(ConfigRefused, match=r"mcp\.private_network is not an MCP setting"):
        create_mcp_config(_section(private_network=["10.0.0.0/8"]))


def test_an_undeclared_word_stops_the_load_naming_the_key():
    with pytest.raises(
        ConfigRefused,
        match=(
            r"agent_config\.yaml mcp\.servers\[ledger\]\.auth: "
            r"no part declares the credential kind 'missing_ticket'"
        ),
    ):
        create_mcp_config(_section({"name": "ledger", **HTTP, "auth": "missing_ticket"}))


def test_a_word_of_a_pack_that_does_not_run_is_named_as_that_packs(deploy):
    deploy(on_disk=[_declaring("acme", "acme_ticket")])
    with pytest.raises(
        ConfigRefused,
        match=r"'acme_ticket' is declared by the pack 'acme', which this deployment does not run",
    ):
        create_mcp_config(_section({"name": "ledger", **HTTP, "auth": "acme_ticket"}))


@pytest.mark.asyncio
async def test_a_running_packs_word_is_the_kind_the_relay_asks(deploy, monkeypatch):
    deploy("acme", on_disk=[_declaring("acme", "acme_ticket")])
    (server,) = create_mcp_config(_section({"name": "ledger", **HTTP, "auth": "acme_ticket"})).servers
    monkeypatch.setattr(
        "src.server.runtime.agent_config", SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    )
    monkeypatch.setattr(
        "src.server.services.mcp_config.account_disabled_builtins",
        AsyncMock(return_value=frozenset()),
    )

    platform = await credentials.platform_server(
        {"server_name": "ledger", "destination_url": URL, "user_id": "user-1"}
    )

    assert platform.kind is KIND
    assert platform.account is None


@pytest.mark.parametrize("running", [False, True], ids=["on disk", "running"])
@pytest.mark.parametrize(
    ("on_disk", "refusal"),
    [
        (
            [_declaring("acme", "ticket"), _declaring("tenant", "ticket")],
            "the packs 'acme' and 'tenant' both declare the credential kind 'ticket'",
        ),
        (
            [_declaring("acme", "firecrawl_account")],
            "the part 'server.mcp' and the pack 'acme' both declare the credential "
            "kind 'firecrawl_account'",
        ),
        (
            [_declaring("acme", "data_token")],
            "the pack 'acme' declares the credential kind 'data_token', which is the "
            "computer's own data token",
        ),
        (
            [
                _declaring(
                    "acme", "ticket",
                    kind=CredentialKind(sets=frozenset({"Host"}), credential_for=AsyncMock()),
                )
            ],
            "the pack 'acme' declares the credential kind 'ticket' setting the header "
            "'host', which the relay keeps for itself",
        ),
    ],
)
def test_a_word_no_part_may_declare_stops_the_clash_check(deploy, on_disk, refusal, running):
    # Turning a pack on never decides who owns a word.
    names = [pack.name for pack in on_disk] if running else []
    with pytest.raises(PackError, match=refusal):
        deploy(*names, on_disk=on_disk)


@pytest.mark.asyncio
async def test_only_the_headers_a_kind_sets_reach_the_vendor():
    sent = {"Authorization": "Bearer t", "X-Tenant": "other", "mcp-name": "elsewhere"}
    # Built here rather than declared, which would refuse the reserved name.
    kind = CredentialKind(
        sets=frozenset({"Authorization", "mcp-name"}),
        credential_for=AsyncMock(return_value=Credential(headers=sent)),
    )
    caller = Caller(user_id="user-1", computer_id=None, server_name="ledger", tool_name="search")

    credential = await credentials._platform_credential(
        caller, PlatformServer(config=MCPServerConfig(name="ledger", **HTTP), kind=kind)
    )

    # The client the relay names goes with every call, whatever the kind sets.
    assert credential.headers == {"authorization": "Bearer t", "user-agent": "LangAlpha"}
    kind.credential_for.assert_awaited_once_with(caller)


def test_a_server_on_a_kind_whose_deployment_lacks_its_settings_is_turned_off(
    deploy, caplog
):
    unset = CredentialKind(
        sets=frozenset({"authorization"}),
        credential_for=AsyncMock(),
        missing=lambda: "ACME_TICKET_KEY is not set",
    )
    deploy(
        "acme", "tenant",
        on_disk=[_declaring("acme", "acme_ticket", kind=unset), _declaring("tenant", "tenant_ticket")],
    )
    config = SimpleNamespace(mcp=SimpleNamespace(servers=[
        MCPServerConfig(name="ledger", **HTTP, auth="acme_ticket"),
        MCPServerConfig(name="desk", **HTTP, auth="tenant_ticket"),
    ]))

    with patch("src.config.env.EGRESS_RELAY_SECRET", "s" * 32), caplog.at_level(logging.WARNING):
        disable_unreachable_platform_servers(config)

    assert [s.enabled for s in config.mcp.servers] == [False, True]
    # The kind's own words, so the operator learns which setting.
    assert (
        "MCP server 'ledger' is turned off: its credential kind 'acme_ticket' cannot "
        "run here: ACME_TICKET_KEY is not set"
    ) in caplog.text


class TestBundledWords:
    """A bundle's server whose word cannot be served here is left out, and
    its override with it, rather than stopping the load."""

    @pytest.fixture
    def bundle(self, monkeypatch, tmp_path):
        root = tmp_path / "plugins"
        (root / "data").mkdir(parents=True)
        monkeypatch.setattr(plugins, "BUNDLES_DIR", root)

        def write(word: str) -> None:
            (root / "data" / "plugin.json").write_text(json.dumps({
                "name": "data",
                "extensions": {"ai.langalpha": {"servers": {"ledger": {"auth": word}}}},
            }))
            (root / "data" / "mcp.json").write_text(json.dumps(
                {"mcpServers": {"ledger": {"type": "streamable-http", "url": URL}}}
            ))

        return write

    @pytest.mark.parametrize(
        ("word", "level", "said"),
        [
            ("missing_ticket", logging.ERROR, "no part declares the credential kind 'missing_ticket'"),
            ("acme_ticket", logging.INFO, "is declared by the pack 'acme'"),
            ("firecrawl_account", logging.WARNING, "no application is installed in this process"),
        ],
        ids=["undeclared", "a pack that does not run", "no application"],
    )
    def test_its_server_and_override_are_left_out(
        self, bundle, deploy, hosting, caplog, word, level, said
    ):
        deploy(on_disk=[_declaring("acme", "acme_ticket")])
        if word == "firecrawl_account":
            hosting(Host())
            plugins._say_no_host.cache_clear()
        bundle(word)

        with caplog.at_level(logging.INFO, logger=plugins.logger.name):
            config = create_mcp_config(_section({"name": "ledger", "tools": ["search"]}))

        assert config.servers == []
        assert [r.levelno for r in caplog.records if said in r.getMessage()] == [level]

    def test_every_shipped_word_is_the_data_token_or_declared(self, monkeypatch):
        monkeypatch.setattr(plugins, "BUNDLES_DIR", SHIPPED_BUNDLES[0])
        monkeypatch.setattr(plugins, "bundle_folders", SHIPPED_BUNDLES[1])
        declared = builtin_parts.registry().owners

        words = {
            (bundle.name, key): meta.get("auth")
            for bundle in plugins.bundles_on_disk()
            for key, meta in (bundle.namespace.get("servers") or {}).items()
            if isinstance(meta, dict) and meta.get("auth") is not None
        }

        assert words, "no shipped bundle names a credential"
        assert {
            where: word
            for where, word in words.items()
            if word != "data_token" and word not in declared
        } == {}


def test_a_users_own_server_never_names_a_credential_kind():
    # The relay would attach a credential the host keeps to a destination
    # the user chose.
    from src.server.models.mcp_server import McpServerInput

    with pytest.raises(ValidationError, match="needs a built-in http server"):
        MCPServerConfig(name="mine", source="user", auth="firecrawl_account", **HTTP)
    with pytest.raises(ValidationError, match="'auth' is not allowed"):
        McpServerInput(name="mine", **HTTP, auth="firecrawl_account")


def test_with_no_application_only_the_data_token_is_a_word(hosting):
    hosting(Host())
    (server,) = create_mcp_config(_section({"name": "prices", **HTTP, "auth": "data_token"})).servers
    assert server.auth == "data_token"
    with pytest.raises(ConfigRefused, match="no application is installed"):
        create_mcp_config(_section({"name": "crawl", **HTTP, "auth": "firecrawl_account"}))
