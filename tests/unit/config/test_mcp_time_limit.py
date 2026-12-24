"""Where a built-in's own time limit (``timeout_seconds``) may be declared.

Only the relay enforces it, so only a built-in http server the relay dials
may set one, and never past the longest the relay's concurrency slot outlives.
A refusal names the key, since the server would otherwise run under a clock
nobody wrote.
"""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from harness.config import ConfigRefused, plugins
from harness.config.core import MAX_RELAY_TIMEOUT_S, MCPServerConfig
from harness.config.utils import create_mcp_config


def _section(*servers: dict) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers)}


def _relayed(**overrides) -> dict:
    return {
        "name": "warehouse",
        "transport": "http",
        "url": "https://warehouse.example.com/mcp",
        "relay": True,
        **overrides,
    }


@pytest.mark.parametrize("limit", [1, 1.5, 180, MAX_RELAY_TIMEOUT_S])
def test_a_relayed_builtin_takes_a_limit_up_to_the_longest(limit):
    (server,) = create_mcp_config(_section(_relayed(timeout_seconds=limit))).servers

    assert server.timeout_seconds == limit


def test_a_builtin_on_a_credential_kind_takes_one_too():
    server = MCPServerConfig(
        **_relayed(relay=False, auth="firecrawl_account", timeout_seconds=120)
    )

    assert server.relay_bound and server.timeout_seconds == 120


@pytest.mark.parametrize(
    "limit",
    [0, 0.5, -5, MAX_RELAY_TIMEOUT_S + 1, True, "120", "slow", float("nan"), float("inf")],
)
def test_a_limit_outside_the_range_stops_the_load_naming_the_key(limit):
    with pytest.raises(
        ConfigRefused, match=r"agent_config\.yaml mcp\.servers\[warehouse\]\.timeout_seconds: "
    ):
        create_mcp_config(_section(_relayed(timeout_seconds=limit)))


@pytest.mark.parametrize(
    "overrides",
    [
        {"relay": False},
        {"relay": False, "auth": "data_token"},
        {"relay": False, "transport": "stdio", "url": None, "command": "srv"},
    ],
)
def test_a_server_the_relay_does_not_dial_cannot_set_one(overrides):
    with pytest.raises(
        ConfigRefused,
        match=r"mcp\.servers\[warehouse\]: .*timeout_seconds needs a built-in http server",
    ):
        create_mcp_config(_section(_relayed(timeout_seconds=60, **overrides)))


@pytest.mark.parametrize(
    "fields",
    [
        {"source": "user", "relay": False, "oauth_connection_id": "conn-1"},
        {"source": "org", "relay": False, "org_connector_id": "org-1"},
    ],
)
def test_a_users_or_organizations_server_cannot_set_one(fields):
    # Relay-bound too, but not the operator's to let hold the relay that long.
    with pytest.raises(ValidationError, match="timeout_seconds needs a built-in"):
        MCPServerConfig(**_relayed(timeout_seconds=60, **fields))


def test_a_bundle_declares_one_in_its_meta(monkeypatch, tmp_path):
    root = tmp_path / "bundles"
    (root / "data").mkdir(parents=True)
    (root / "data" / "plugin.json").write_text(json.dumps({
        "name": "data",
        "extensions": {"ai.langalpha": {"servers": {
            "warehouse": {"relay": True, "timeout_seconds": 180},
        }}},
    }))
    (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"warehouse": {
        "type": "streamable-http", "url": "https://warehouse.example.com/mcp",
    }}}))
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])

    (server,) = create_mcp_config(_section()).servers

    assert server.timeout_seconds == 180


@pytest.mark.parametrize("limit", [0.5, True, "120", float("nan"), float("inf"), 301])
def test_a_bundle_meta_refuses_what_the_yaml_refuses(limit):
    with pytest.raises(ValidationError) as refused:
        plugins.ServerMeta(relay=True, timeout_seconds=limit)

    assert [e["loc"] for e in refused.value.errors()] == [("timeout_seconds",)]


def test_a_bundle_whose_limit_is_not_finite_is_left_out_naming_the_key(
    monkeypatch, tmp_path, caplog
):
    # JSON as Python reads it takes NaN and Infinity.
    root = tmp_path / "bundles"
    (root / "data").mkdir(parents=True)
    (root / "data" / "plugin.json").write_text(
        '{"name": "data", "extensions": {"ai.langalpha": {"servers": '
        '{"warehouse": {"relay": true, "timeout_seconds": NaN}}}}}'
    )
    (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"warehouse": {
        "type": "streamable-http", "url": "https://warehouse.example.com/mcp",
    }}}))
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])

    assert create_mcp_config(_section()).servers == []
    assert "timeout_seconds" in caplog.text
