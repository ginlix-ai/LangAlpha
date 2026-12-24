"""The relay's own refusals on a connection to a connector family's member,
run with no pack.

A connector family claims a host when a pack runs, but what the relay refuses
on such a connection is the base's: a JSON-RPC method off the governed set,
and a governed tool call whose arguments spell one key two ways. These run on
a synthetic family, so the no-pack session proves them too. The family's own
checks (the order gate) are its pack's, tested there.
"""

from __future__ import annotations

import json
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import connector_families
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.relay import prepare_relay
from src.server.services.egress.relay_jwt import CALLER_HOST, CALLER_SANDBOX, RelayClaims

USER_ID = "usr-family-guards-0001"
WORKSPACE_ID = "11111111-2222-3333-4444-666666666666"
GRANT_ID = "aaaaaaaa-bbbb-cccc-dddd-ffffffffffff"
CONNECTION_ID = "ffffffff-eeee-dddd-cccc-aaaaaaaaaaaa"

#: A host no pack claims, made a member of the synthetic family below.
DESTINATION = "https://mcp.acme.test/mcp"
MEMBER = "acme"
GOVERNED_TOOL = "acme_place"

CLAIMS = RelayClaims(
    user_id=USER_ID,
    workspace_id=WORKSPACE_ID,
    sandbox_id="sbx-family-guards-0001",
    jti="jti-family-guards-0001",
    expires_at=2_000_000_000,
)


class _Dialled(Exception):
    """The frame passed every check and the relay went to dial the vendor."""


class _Family:
    """A connector family that governs ``GOVERNED_TOOL`` on ``MEMBER`` and
    lets every call through, noting each one it was asked about."""

    name = "synthetic"

    def __init__(self) -> None:
        self.asked: list[tuple[str, dict]] = []

    async def authorize_frame(self, member, *, tool, arguments, user_id, headers):
        self.asked.append((tool, dict(arguments)))
        return None


def _grant() -> dict:
    return {
        "user_id": USER_ID,
        "workspace_id": WORKSPACE_ID,
        "kind": "oauth_mcp",
        "connection_id": CONNECTION_ID,
        "server_name": None,
        "destination_url": DESTINATION,
        "allowed_methods": ["POST"],
        "granted_capabilities": ["read"],
        "tool_direct_only": [],
        "grant_status": "active",
        "connection_status": "connected",
    }


def _frame(method: str, params: dict | None = None, *, notification: bool = False) -> bytes:
    frame: dict = {"jsonrpc": "2.0", "method": method}
    if not notification:
        frame["id"] = 9
    if params is not None:
        frame["params"] = params
    return json.dumps(frame).encode()


def _call(arguments: dict, tool: str = GOVERNED_TOOL) -> bytes:
    return _frame("tools/call", {"name": tool, "arguments": arguments})


@pytest.fixture
def family():
    return _Family()


class _Relay:
    """``prepare_relay`` for one grant to ``DESTINATION``; ``member`` says
    whether the synthetic family claims it. A frame every check passes
    raises ``_Dialled`` where the relay pins the vendor's address."""

    def __init__(self) -> None:
        self.member = True

    async def run(self, body: bytes, claims=None):
        with (
            patch(
                "src.server.services.egress.relay.fetch_grant_for_relay",
                AsyncMock(return_value=_grant()),
            ),
            patch(
                "src.server.services.egress.relay.pin_public_url",
                AsyncMock(side_effect=_Dialled),
            ),
        ):
            return await prepare_relay(GRANT_ID, claims=claims or CLAIMS, raw_body=body)


@pytest.fixture
def relay(monkeypatch, family):
    relay = _Relay()

    def _member_for_url(url):
        return MEMBER if relay.member and url == DESTINATION else None

    def _governing_family(member, tool):
        return family if member == MEMBER and tool == GOVERNED_TOOL else None

    monkeypatch.setattr(connector_families, "member_for_url", _member_for_url)
    monkeypatch.setattr(connector_families, "governing_family", _governing_family)
    return relay


# -- a member's connection forwards only the governed methods -----------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        _frame("resources/read", {"uri": "file:///orders"}),
        _frame("prompts/get", {"name": "place"}),
        _frame("completion/complete", {}),
        _frame("logging/setLevel", {"level": "debug"}),
    ],
    ids=["resources/read", "prompts/get", "completion/complete", "logging/setLevel"],
)
async def test_a_method_off_the_governed_set_is_refused_on_a_members_connection(relay, body):
    with pytest.raises(RelayRejection) as excinfo:
        await relay.run(body)

    assert (excinfo.value.status, excinfo.value.code) == (403, RelayError.METHOD_BLOCKED)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("caller", "uri", "served"),
    [
        (CALLER_HOST, "ui://acme/view", True),
        (CALLER_HOST, "file:///orders", False),
        (CALLER_SANDBOX, "ui://acme/view", False),
    ],
)
async def test_only_the_host_reads_a_page_and_nothing_else_on_a_members_connection(relay, caller, uri, served):
    """The page a tool's result is shown in is the server's published template."""
    claims = replace(CLAIMS, caller=caller)
    with pytest.raises(_Dialled if served else RelayRejection):
        await relay.run(_frame("resources/read", {"uri": uri}), claims)


@pytest.mark.asyncio
async def test_the_same_method_is_not_refused_where_no_family_claims_the_host(relay):
    relay.member = False

    with pytest.raises(_Dialled):
        await relay.run(_frame("resources/read", {"uri": "file:///orders"}))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [_frame("tools/list"), _frame("ping"), _frame("notifications/cancelled", {"requestId": 7}, notification=True)],
    ids=["tools/list", "ping", "cancelled"],
)
async def test_a_governed_method_reaches_the_vendor_on_a_members_connection(relay, body):
    with pytest.raises(_Dialled):
        await relay.run(body)


@pytest.mark.asyncio
async def test_a_tool_call_with_no_id_is_refused_on_a_members_connection(relay, family):
    body = _frame("tools/call", {"name": GOVERNED_TOOL, "arguments": {}}, notification=True)

    with pytest.raises(RelayRejection) as excinfo:
        await relay.run(body)

    assert (excinfo.value.status, excinfo.value.code) == (400, RelayError.BAD_REQUEST)
    assert family.asked == []


# -- a governed call spells each key once -------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "arguments",
    [
        {"qty": 1, "QTY": 100},
        {"qty": 1, "Qty": 100},
        {"trd_side": "BUY", "trd-side": "SELL"},
        {"legs": [{"qty": 1, "Qty": 2}]},
    ],
    ids=["upper", "title", "separator", "nested"],
)
async def test_a_governed_call_with_two_spellings_of_one_key_is_refused(relay, family, arguments):
    """The family approves the value it reads under one spelling, and a
    lenient vendor may read the other, so the family is never asked."""
    with pytest.raises(RelayRejection) as excinfo:
        await relay.run(_call(arguments))

    assert (excinfo.value.status, excinfo.value.code) == (400, RelayError.BAD_REQUEST)
    assert family.asked == []


@pytest.mark.asyncio
async def test_a_governed_call_with_each_key_once_reaches_its_family(relay, family):
    arguments = {"qty": 1, "trd_side": "BUY", "legs": [{"qty": 1}]}

    with pytest.raises(_Dialled):
        await relay.run(_call(arguments))

    assert family.asked == [(GOVERNED_TOOL, arguments)]


@pytest.mark.asyncio
async def test_an_ungoverned_call_on_a_members_connection_is_not_read_for_spellings(relay, family):
    with pytest.raises(_Dialled):
        await relay.run(_call({"qty": 1, "QTY": 100}, tool="acme_quote"))

    assert family.asked == []


@pytest.mark.asyncio
async def test_closed_catalog_consistent_from_discovery_to_relay(relay, monkeypatch):
    from src.server.services.connector_families import Curation, Curated, Group
    from src.server.services.mcp_tool_split import split_server_tools
    from src.server.services.tool_binding import inputs_from_row, resolve_plan

    policy = Curated(
        {"read": Group("read", 0)},
        Curation(tools={"read": ("acme_quote",)}, allow_unclassified=False),
    )
    monkeypatch.setattr(connector_families, "curated", lambda member: policy)
    candidates = ["acme_quote", "acme_future"]
    plan = resolve_plan(MEMBER, ["read"], inputs_from_row({"transport": "http"}), candidates=candidates)
    assert set(plan.by_tool) == {"acme_quote"}
    sandbox, direct = split_server_tools(
        [{"name": tool} for tool in candidates], denied=frozenset(), plan=plan, vendor=MEMBER,
    )
    assert sandbox == [{"name": "acme_quote"}] and direct is None
    with pytest.raises(RelayRejection) as excinfo:
        await relay.run(_call({}, "acme_future"))
    assert (excinfo.value.status, excinfo.value.code) == (403, RelayError.TOOL_BLOCKED)
    with pytest.raises(_Dialled):
        await relay.run(_call({}, "acme_quote"))
