"""Marquee runs as a data server of our own on the computer; Bloomberg, whose
bridge sits beside a Terminal, is reached only through the relay."""

from __future__ import annotations

import pytest

from harness.config.plugins import ServerMeta, _server, bundles_on_disk

pytestmark = pytest.mark.pack("institutional")


def _servers(monkeypatch: pytest.MonkeyPatch) -> dict:
    monkeypatch.setenv("GS_MARQUEE_CLIENT_ID", "id")
    monkeypatch.setenv("GS_MARQUEE_CLIENT_SECRET", "secret")
    monkeypatch.setenv("BLOOMBERG_MCP_URL", "http://127.0.0.1:8765/mcp")
    monkeypatch.setenv("BLOOMBERG_MCP_TOKEN", "x" * 32)
    built = {}
    for bundle in bundles_on_disk():
        if bundle.pack != "institutional":
            continue
        metas = bundle.namespace["servers"]
        for key, entry in bundle.servers.items():
            built[key] = _server(key, entry, ServerMeta(**metas[key]))
    return built


def test_marquee_runs_on_the_computer_like_the_other_data_servers(monkeypatch):
    marquee = _servers(monkeypatch)["gs_marquee"]
    assert marquee.transport == "stdio"
    assert marquee.command == "uv"
    assert marquee.args[:2] == ["run", "python"]
    assert set(marquee.env) == {"GS_MARQUEE_CLIENT_ID", "GS_MARQUEE_CLIENT_SECRET"}


def test_bloomberg_is_reached_only_through_the_relay(monkeypatch):
    bloomberg = _servers(monkeypatch)["bloomberg"]
    # relay: the computer never learns the url or the token; optional: a
    # Terminal that is switched off does not fail the backend's health.
    assert bloomberg.transport == "http"
    assert bloomberg.relay is True
    assert bloomberg.readiness == "optional"
    # The token comes from the pack's credential kind, so an unset one turns
    # the server off at startup rather than failing its discovery.
    assert bloomberg.auth == "bloomberg_bridge"
    assert bloomberg.headers == {}


def test_dataquery_is_jpmorgans_hosted_server_signed_in_by_the_relay(monkeypatch):
    dataquery = _servers(monkeypatch)["jpm_dataquery"]
    assert dataquery.transport == "http"
    assert dataquery.url == "https://api-dataquery.jpmchase.com/research/dataquery-authe/v2/mcp"
    # The token is minted in the backend from the deployment's client; the
    # client secret never rides in a header the computer could read.
    assert dataquery.auth == "jpm_dataquery"
    assert dataquery.headers == {}
    assert dataquery.readiness == "optional"
