"""A brokerage's host on a server that does not run finance: recognised and
refused at every door, never served as an ordinary connector. Saved, edited
onto, imported, installed by a plugin, turned on or connected: refused (403).
A stored row resolves as not running with nothing planned, an organization's
connector there is left out, and the relay refuses every frame to it."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.models.mcp_server import McpServerInput, ParsedMcpServer
from src.server.services.policy import ALLOW_ALL
from tests.unit.server.policy_standing import standing_under

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("without_finance")]

OWN_URL = "https://acme.example.test/mcp"
BROKER_URL = "https://mcp.moomoo.com/mcp"


def _unavailable(excinfo):
    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == {
        "message": "This connector is not available on this server.",
        "type": "connector_unavailable",
    }


# --- saving one --------------------------------------------------------------


async def test_saving_a_brokerage_host_is_refused_before_the_policy_is_read():
    from src.server.services.mcp_saves import CatalogAdd

    placed = AsyncMock()
    with (
        standing_under(ALLOW_ALL) as asked,
        patch("src.server.services.mcp_saves.refuse_unplaceable", placed),
        pytest.raises(HTTPException) as refused,
    ):
        await CatalogAdd(
            "u", McpServerInput(name="mine", transport="http", url=BROKER_URL)
        ).refuse()
    _unavailable(refused)
    asked.assert_not_awaited()
    placed.assert_not_awaited()


async def test_an_ordinary_server_is_still_saved():
    from src.server.services.mcp_saves import CatalogAdd

    placed = AsyncMock()
    with standing_under(ALLOW_ALL), patch(
        "src.server.services.mcp_saves.refuse_unplaceable", placed
    ):
        await CatalogAdd(
            "u", McpServerInput(name="acme", transport="http", url=OWN_URL)
        ).refuse()
    placed.assert_awaited_once()


async def test_a_shipped_brokerage_sign_in_is_refused():
    from src.server.services.mcp_saves import BrokerageAdd

    placed = AsyncMock()
    with (
        patch("src.server.services.mcp_saves.refuse_unplaceable", placed),
        pytest.raises(HTTPException) as refused,
    ):
        await BrokerageAdd("u", "moomoo").refuse()
    _unavailable(refused)
    placed.assert_not_awaited()


async def test_an_edit_onto_a_brokerage_host_is_refused_and_one_off_it_is_not():
    from src.server.services.mcp_saves import ServerEdit

    with pytest.raises(HTTPException) as refused:
        await ServerEdit(
            "u", "mine", McpServerInput(name="mine", transport="http", url=BROKER_URL)
        ).refuse()
    _unavailable(refused)
    await ServerEdit(
        "u", "mine", McpServerInput(name="mine", transport="http", url=OWN_URL)
    ).refuse()


async def test_turning_one_on_is_refused_and_off_is_not():
    from src.server.services import mcp_catalog

    row = {"name": "mine", "transport": "http", "url": BROKER_URL, "enabled": False}
    switch = AsyncMock(return_value={"name": "mine"})
    with (
        patch.object(mcp_catalog, "get_catalog_server", AsyncMock(return_value=row)),
        patch.object(mcp_catalog, "set_catalog_server_enabled", switch),
        patch("src.server.services.mcp_oauth.lifecycle.revoke_live_grants", AsyncMock()),
    ):
        with pytest.raises(HTTPException) as refused:
            await mcp_catalog.apply_catalog_enabled("u", "mine", True)
        switch.assert_not_awaited()
        await mcp_catalog.apply_catalog_enabled("u", "mine", False)
    _unavailable(refused)
    switch.assert_awaited_once_with("u", "mine", False)


async def test_connecting_one_is_refused_before_anything_is_dialled():
    from src.server.services.mcp_oauth import connect

    row = {"name": "mine", "transport": "http", "url": BROKER_URL}
    started = AsyncMock()
    with (
        patch.object(connect, "get_catalog_server", AsyncMock(return_value=row)),
        patch.object(connect, "start_sign_in", started),
        pytest.raises(HTTPException) as refused,
    ):
        await connect.start_connect("u", "mine")
    _unavailable(refused)
    started.assert_not_awaited()


# --- importing ---------------------------------------------------------------


@pytest.mark.parametrize("at", [0, 1, 2])
async def test_an_import_is_refused_whichever_entry_is_the_brokerage(at):
    from src.server.services.mcp_import import refuse_user_connector_import

    configs = [{"url": OWN_URL}, {"command": "npx"}, {"url": OWN_URL}]
    configs[at] = {"url": BROKER_URL}
    parsed = [ParsedMcpServer(str(i), str(i), False, c) for i, c in enumerate(configs)]
    with standing_under(ALLOW_ALL), pytest.raises(HTTPException) as refused:
        await refuse_user_connector_import("u", parsed)
    _unavailable(refused)


async def test_the_import_route_refuses_before_anything_lands():
    from src.server.app.mcp_catalog import import_servers

    body = {"mcpServers": {"acme": {"url": OWN_URL}, "broker": {"url": BROKER_URL}}}
    with (
        standing_under(ALLOW_ALL),
        patch("src.server.app.mcp_catalog.run_mcp_import", AsyncMock()) as ran,
        pytest.raises(HTTPException) as refused,
    ):
        await import_servers("u", body=body)
    _unavailable(refused)
    ran.assert_not_awaited()


# --- a plugin ----------------------------------------------------------------


async def test_a_plugins_brokerage_server_is_skipped_and_the_rest_lands():
    from src.server.services.plugins.mcp import _plan_entry, withhold_own_connectors

    plans = [
        _plan_entry("acme", {"type": "streamable-http", "url": OWN_URL}),
        _plan_entry("broker", {"type": "streamable-http", "url": BROKER_URL}),
    ]
    with standing_under(ALLOW_ALL):
        await withhold_own_connectors("u", plans)
    assert [p.installable for p in plans] == [True, False]
    assert plans[1].skip_code == "connector_unavailable"
    assert plans[1].skip_reason == "this connector is not available on this server"


# --- a stored row ------------------------------------------------------------


async def test_a_stored_row_resolves_not_running_with_nothing_planned():
    from src.server.services.mcp_config import Origin, State
    from tests.unit.server.services.test_resolve_mcp_config import (
        _base_config,
        _resolve,
        _user_row,
    )

    with standing_under(ALLOW_ALL):
        resolved = await _resolve(
            _base_config(),
            [],
            user_rows=[_user_row("acme"), _user_row("mine", url=BROKER_URL)],
        )
    by_name = {e.name: e for e in resolved.entries}
    assert [e.name for e in resolved.entries] == ["acme", "mine"]
    mine = by_name["mine"]
    assert (mine.origin, mine.state) == (Origin.USER, State.DISABLED)
    assert mine.binding_plan is None and mine.denied_tools is None
    assert [s.name for s in resolved.servers] == ["acme"]
    assert "mine" not in resolved.binding_plans_by_name
    assert "mine" not in resolved.denied_tools_by_name



async def test_a_row_this_workspace_tombstoned_stays_tombstoned():
    from src.server.services.mcp_config import State
    from tests.unit.server.services.test_resolve_mcp_config import (
        _base_config,
        _resolve,
        _user_row,
        _ws_row,
    )

    with standing_under(ALLOW_ALL):
        resolved = await _resolve(
            _base_config(),
            [_ws_row("mine", source="user")],
            user_rows=[_user_row("mine", url=BROKER_URL)],
        )
    (mine,) = resolved.entries
    assert mine.state is State.TOMBSTONED
    assert mine.binding_plan is None and resolved.servers == []


# --- an organization's connector ---------------------------------------------


async def test_an_organization_connector_at_a_brokerage_host_is_left_out():
    from src.server.services.account_contract import Account, Org, OrgConnector
    from src.server.services.org_connectors import org_connectors_for

    crm = OrgConnector(id="c1", name="crm", url=OWN_URL, auth="shared", revision="r")
    broker = OrgConnector(id="c2", name="b", url=BROKER_URL, auth="shared", revision="r")
    account = Account(org=Org("o1", "Acme"), connectors=(crm, broker))
    OC = "src.server.services.org_connectors"
    with (
        patch(f"{OC}.is_feature_enabled_system", return_value=True),
        patch(f"{OC}.account_for", new=AsyncMock(return_value=account)),
        patch(
            "src.server.services.features.feature_enabled_for_account",
            new=AsyncMock(return_value=True),
        ),
    ):
        assert await org_connectors_for("u") == (crm,)


# --- every frame -------------------------------------------------------------


@pytest.mark.parametrize("kind", ["header_mcp", "oauth_mcp"])
async def test_the_relay_refuses_every_frame_before_anything_else_is_read(kind):
    from src.server.services.egress.errors import RelayError, RelayRejection
    from tests.unit.server.test_policy_user_connectors_gates import _own_grant, relay_frame

    resolve = AsyncMock()
    with standing_under(ALLOW_ALL) as asked, pytest.raises(RelayRejection) as refused:
        await relay_frame(_own_grant(kind, url=BROKER_URL), resolve)
    assert (refused.value.status, refused.value.code) == (403, RelayError.POLICY_WITHHELD)
    assert str(refused.value.detail) == "this connector is not available on this server"
    asked.assert_not_awaited()
    resolve.assert_not_awaited()
