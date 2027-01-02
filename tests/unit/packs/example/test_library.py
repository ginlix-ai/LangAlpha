"""Exercise the sample library through the pack registry with finance disabled."""

from unittest.mock import AsyncMock

import pytest

from src.server.app import mcp_catalog
from src.server.services import connector_families as families
from src.server.services.egress import relay
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.mcp_config import user_row_to_server_config
from src.server.services.mcp_discovery import (
    ToolSnapshotIndex,
    mcp_discovery_fingerprint,
)
from src.server.services.mcp_oauth import connect
from src.server.services.mcp_tool_split import build_direct_entries
from src.server.services.tool_binding import inputs_from_row, resolve_plan
from tests.unit.server.services import test_egress_relay_family_guards as frames
from tests.unit.server.services import test_mcp_oauth_connect as oauth
from tests.unit.server.services.test_mcp_oauth_connect import (
    phase1 as phase1,
    phase2 as phase2,
    redis as redis,
)

URL = "https://library.example.test/mcp"
MEMBER = "example_library"
ROW = {"name": "my_books", "url": URL, "transport": "http"}


@pytest.fixture
def library(deploy):
    deploy("example")
    preset = families.preset_for_url(URL)
    assert preset and preset.name == MEMBER
    return preset


def test_library_stays_reserved_without_the_pack(deploy):
    deploy()
    assert families.unserved(URL) == "example"
    assert MEMBER in families.reserved_names()
    assert families.preset_for_url(URL) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selected,offline,scope",
    [
        (["catalog"], False, "books:read"),
        (["catalog"], True, "books:read offline_access"),
        (["catalog", "notes"], True, "books:read notes:read offline_access"),
    ],
)
async def test_library_consent(
    library, monkeypatch, redis, phase1, phase2, selected, offline, scope
):
    advertised = ["books:read", "notes:read", "notes:publish"]
    if offline:
        advertised.append("offline_access")
    phase1.catalog_row = ROW
    phase1.client_info = oauth._client_info(scope=" ".join(advertised))
    metadata = oauth._as_metadata(scopes_supported=advertised)
    monkeypatch.setattr(
        connect,
        "_discover",
        AsyncMock(return_value=(None, metadata, oauth.ISSUER, "notes:publish")),
    )
    register = AsyncMock(wraps=connect._register_client)
    monkeypatch.setattr(connect, "_register_client", register)
    phase2.payload = oauth._token_payload(scope="books:read")

    started = await connect.start_connect(
        oauth.USER_ID, ROW["name"], granted_capabilities=selected
    )
    assert register.await_args.kwargs["client_metadata"].scope == scope
    params = oauth._query(started.authorize_url)
    assert params["scope"] == scope
    assert params.get("prompt") == ("consent" if offline else None)
    assert redis.only_record()["scope"] == scope
    await oauth._callback(started, code="test-code")
    [saved] = phase2.upserts
    assert phase2.consented == ["connection-1"]
    assert saved["server_url"] == library.url
    assert saved["granted_capabilities"] == ["catalog"]


@pytest.mark.asyncio
async def test_library_discovery_and_binding(library, monkeypatch):
    server = user_row_to_server_config(ROW)
    names = ["search_books", "read_notes", "publish_notes"]
    snapshot = {
        "server_name": server.name,
        "config_hash": mcp_discovery_fingerprint(server),
        "status": "ok",
        "tools": [{"name": name} for name in names],
    }
    monkeypatch.setattr(mcp_catalog, "get_catalog_server", AsyncMock(return_value=ROW))
    monkeypatch.setattr(
        mcp_catalog, "get_user_tool_schemas", AsyncMock(return_value=[snapshot])
    )
    catalog = await mcp_catalog.get_server_tools(server.name, oauth.USER_ID)
    assert {
        t["name"]: (t["capability"], t["always_denied"]) for t in catalog["tools"]
    } == {
        "search_books": ("catalog", False),
        "read_notes": ("notes", False),
        "publish_notes": (None, True),
    }

    # What a page the agent wrote may call with nobody watching.
    policy = families.curated(library.name)
    assert [name for name in names if policy.reads(name)] == ["search_books", "read_notes"]

    groups = ["catalog", "notes"]
    plan = resolve_plan(library.name, groups, inputs_from_row(ROW), candidates=names)
    assert set(plan.by_tool) == {"search_books", "read_notes"}
    sandbox, direct = build_direct_entries(
        [server],
        ToolSnapshotIndex(user_rows=[snapshot]),
        denied={server.name: families.denied_tools(library.name, groups)},
        plans={server.name: plan},
    )
    assert [t["name"] for t in sandbox[server.name]] == ["search_books", "read_notes"]
    assert not direct


@pytest.mark.asyncio
async def test_library_relay_checks_saved_consent_and_unknown_tools(
    library, monkeypatch
):
    grant = {
        **frames._grant(),
        "destination_url": library.url,
        "granted_capabilities": ["catalog"],
    }
    monkeypatch.setattr(relay, "fetch_grant_for_relay", AsyncMock(return_value=grant))
    pin = AsyncMock(side_effect=frames._Dialled)
    monkeypatch.setattr(relay, "pin_public_url", pin)

    async def call(tool):
        await relay.prepare_relay(
            frames.GRANT_ID, claims=frames.CLAIMS, raw_body=frames._call({}, tool)
        )

    for name in ("read_notes", "publish_notes"):
        with pytest.raises(RelayRejection) as refusal:
            await call(name)
        assert (refusal.value.status, refusal.value.code) == (
            403,
            RelayError.TOOL_BLOCKED,
        )
    pin.assert_not_awaited()
    with pytest.raises(frames._Dialled):
        await call("search_books")
