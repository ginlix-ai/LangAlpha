"""A connector family governs its own tools' calls: the registry says which
tools those are and which a policy rule withholds, and the relay asks the
family to authorise each such frame, claims it right before it is sent and
has the family audit it once answered. With no pack running nothing is
governed, and a host a pack on disk claims is refused before anything else."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlsplit

import httpx
import pytest

from src.config.models import PolicyLayer
from src.packs import Pack, ServerPart
from src.server.services import brokerage_capabilities as capabilities
from src.server.services import connector_families
from src.server.services.brokerages import BROKERAGES
from src.server.services.connector_families import (
    UNSERVED_REASON,
    Curation,
    GovernedAction,
    Group,
    Preset,
)
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.relay import (
    log_governed_frame,
    open_upstream,
    prepare_relay,
)
from src.server.services.egress.relay_jwt import CALLER_HOST, RelayClaims
from src.server.services.mcp_oauth.lifecycle import AccessToken
from src.server.services.policy import ALLOW_ALL, merge
from tests.unit.server.policy_standing import standing_under

USER = "usr-governed-0001"
WORKSPACE = "11111111-2222-3333-4444-555555555555"
ACME_URL = "https://a.test/mcp"
ARGS = {"side": "BUY", "qty": 1}
HEADERS = {"X-Something": "kept"}
CLAIMS = RelayClaims(
    user_id=USER,
    workspace_id=WORKSPACE,
    sandbox_id=None,
    jti="jti-governed",
    expires_at=2_000_000_000,
    caller=CALLER_HOST,
    computer_id="cmp-governed",
)
NO_TRADING = merge(None, PolicyLayer.model_validate({"trading": False}))


class _Frame:
    def __init__(self, events: list, lost: bool = False) -> None:
        self.events = events
        self.lost = lost

    async def claim(self) -> None:
        self.events.append("claim")
        if self.lost:
            raise RelayRejection(403, RelayError.EXECUTION_REQUIRED)

    def audit(self, machine: str, status: int) -> None:
        self.events.append(("audit", machine, status))


class _Acme:
    """A made-up family at ``a.test``: ``look`` reads, ``place`` is governed
    and under the family's rule."""

    name = "acme_family"
    policy_rule = "trading"

    def __init__(self) -> None:
        self.events: list = []
        self.asked: list = []
        self.refusal: RelayRejection | None = None
        self.lost = False

    def member_for_url(self, url):
        return "acme" if urlsplit(url or "").hostname == "a.test" else None

    def presets(self):
        return {"acme": Preset(name="acme", label="Acme", url=ACME_URL, description="")}

    def groups(self):
        return (Group("read", 10), Group("write", 20, rule_gated=True))

    def curation(self, member):
        if member != "acme":
            return None
        return Curation(
            tools={"read": ("look",), "write": ("place",)},
            actions={"place": GovernedAction("place", "live")},
        )

    async def authorize_frame(self, member, *, tool, arguments, user_id, headers):
        self.events.append("authorize")
        self.asked.append(
            {"member": member, "tool": tool, "arguments": dict(arguments),
             "user_id": user_id, "headers": dict(headers or {})}
        )
        if self.refusal is not None:
            raise self.refusal
        return _Frame(self.events, lost=self.lost)


@pytest.fixture
def acme(deploy) -> _Acme:
    family = _Acme()
    deploy("acme", on_disk=(
        Pack(name="acme", server=ServerPart(connector_families=lambda: (family,))),
    ))
    return family


def _grant(url: str, **over) -> dict:
    row = {
        "user_id": USER,
        "workspace_id": WORKSPACE,
        "kind": "oauth_mcp",
        "connection_id": "ffffffff-eeee-dddd-cccc-bbbbbbbbbbbb",
        "server_name": None,
        "destination_url": url,
        "allowed_methods": ["POST"],
        "granted_capabilities": ["read", "write"],
        "tool_direct_only": [],
        "grant_status": "active",
        "connection_status": "connected",
    }
    row.update(over)
    return row


def _body(tool: str) -> bytes:
    return json.dumps({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": tool, "arguments": ARGS},
    }).encode()


class _Pinned:
    def pinned_kwargs(self, headers=None):
        return "https://203.0.113.10/mcp", dict(headers or {}), {}


async def _relay(grant: dict, tool: str, events: list, *, policy=ALLOW_ALL, send=True):
    """``prepare_relay`` then the send and the audit, with the database, the
    pin and the vendor stubbed; each seam appends to ``events``."""
    client = MagicMock()
    client.build_request = MagicMock(return_value=object())

    async def _send(*_a, **_k):
        events.append("send")
        return SimpleNamespace(status_code=200, headers=httpx.Headers())

    async def _pin(*_a, **_k):
        events.append("pin")
        return _Pinned()

    client.send = AsyncMock(side_effect=_send)
    with (
        patch("src.server.services.egress.relay.fetch_grant_for_relay", AsyncMock(return_value=grant)),
        patch("src.server.services.egress.relay.pin_public_url", _pin),
        patch("src.server.services.egress.relay.get_relay_client", lambda: client),
        patch(
            "src.server.services.egress.credentials.ensure_fresh_access_token",
            AsyncMock(return_value=AccessToken(
                access_token="t", token_type="Bearer", generation=1, server_url=grant["destination_url"]
            )),
        ),
        patch(
            "src.server.services.egress.credentials.get_connection_by_id",
            AsyncMock(return_value=SimpleNamespace(user_id=USER, server_name="srv")),
        ),
        patch(
            "src.server.services.egress.credentials.get_catalog_server",
            AsyncMock(return_value={"name": "srv", "enabled": True, "transport": "http",
                                    "url": grant["destination_url"]}),
        ),
        patch("src.packs.finance.database.order_attempts.fetch_attempt_status", AsyncMock()) as fetched,
        standing_under(policy) as asked,
    ):
        asked.side_effect = lambda *_a, **_k: events.append("policy") or asked.return_value
        prepared = await prepare_relay("g-1", claims=CLAIMS, raw_body=_body(tool), headers=HEADERS)
        if send:
            response = await open_upstream(prepared, {})
            log_governed_frame(prepared, response.status_code)
        assert fetched.await_count == 0
    return prepared


# --- the registry --------------------------------------------------------------


@pytest.mark.usefixtures("acme")
def test_a_made_up_familys_governed_tools_and_rule_are_its_curation():
    assert connector_families.governed_action("acme", " PLACE ") == GovernedAction("place", "live")
    assert connector_families.governed_action("acme", "look") is None
    assert connector_families.governing_family("acme", "place").name == "acme_family"
    assert connector_families.governing_family("acme", "look") is None
    # Gated group and unclassified are covered; a read is not.
    assert connector_families.withheld_by("acme", "place").policy_rule == "trading"
    assert connector_families.withheld_by("acme", "added_later") is not None
    assert connector_families.withheld_by("acme", "look") is None
    for member in ("zeta", None):
        assert connector_families.governed_action(member, "place") is None
        assert connector_families.withheld_by(member, "place") is None


@pytest.mark.pack("finance")
@pytest.mark.parametrize("brokerage", [b.name for b in BROKERAGES])
def test_the_registry_governs_as_finances_order_map_says(brokerage):
    tools = sorted(frozenset().union(*capabilities.CURATION[brokerage].values()))
    tools += sorted(capabilities.UNCURATED.get(brokerage, ())) + ["no_such_tool"]
    for tool in tools:
        for spelled in (tool, tool.upper()):
            assert connector_families.governed_action(brokerage, spelled) is (
                capabilities.order_tool(brokerage, spelled)
            )
            family = connector_families.withheld_by(brokerage, spelled)
            assert (family is not None) is capabilities.trading_rule_withholds(brokerage, spelled)
            assert family is None or family.policy_rule == "trading"


def test_the_execution_grant_is_one_contextvar_from_every_import_path():
    from harness.agent.middleware.direct_mcp import execution_token
    from src.packs.finance.order_governance import execution_token as guards
    from src.server.services.egress import direct_tools

    assert guards is execution_token
    assert direct_tools.execution_token is execution_token


# --- the relay with no pack --------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.usefixtures("without_finance")
async def test_with_no_pack_an_ordinary_frame_is_authorised_with_nothing_governed():
    events: list = []
    prepared = await _relay(_grant("https://example.com/mcp"), "place_order", events)
    assert prepared.governed is None
    assert events == ["policy", "pin", "send"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("without_finance")
async def test_with_no_pack_a_brokerage_host_is_refused_as_unserved_before_anything():
    moomoo = next(b for b in BROKERAGES if b.name == "moomoo")
    events: list = []
    with pytest.raises(RelayRejection) as refused:
        await _relay(_grant(moomoo.url), "trading_order_place", events)
    assert (refused.value.status, refused.value.code, refused.value.detail) == (
        403, RelayError.POLICY_WITHHELD, UNSERVED_REASON,
    )
    # No policy read, no pin, no send: refused on the address alone.
    assert events == []


# --- the relay with a made-up family -----------------------------------------------


@pytest.mark.asyncio
async def test_a_governed_frame_is_authorised_after_the_rule_and_before_the_pin(acme):
    prepared = await _relay(_grant(ACME_URL), "place", acme.events)
    assert acme.events == ["policy", "authorize", "pin", "claim", "send", ("audit", "cmp-governed", 200)]
    assert acme.asked == [{
        "member": "acme", "tool": "place", "arguments": ARGS,
        "user_id": USER, "headers": HEADERS,
    }]
    assert isinstance(prepared.governed, _Frame)


@pytest.mark.asyncio
async def test_a_read_is_never_put_to_the_family(acme):
    prepared = await _relay(_grant(ACME_URL), "look", acme.events)
    assert prepared.governed is None
    assert acme.events == ["pin", "send"]


@pytest.mark.asyncio
async def test_the_familys_rule_and_the_consent_refuse_before_it_is_asked(acme):
    with pytest.raises(RelayRejection) as withheld:
        await _relay(_grant(ACME_URL), "place", acme.events, policy=NO_TRADING)
    assert (withheld.value.status, withheld.value.code) == (403, RelayError.POLICY_WITHHELD)
    with pytest.raises(RelayRejection) as blocked:
        await _relay(_grant(ACME_URL, granted_capabilities=["read"]), "place", acme.events)
    assert blocked.value.code == RelayError.TOOL_BLOCKED
    assert "authorize" not in acme.events


@pytest.mark.asyncio
async def test_the_familys_refusal_reaches_the_caller_unchanged(acme):
    acme.refusal = RelayRejection(403, RelayError.EXECUTION_REQUIRED, "not this one", retry_after=9)
    with pytest.raises(RelayRejection) as refused:
        await _relay(_grant(ACME_URL), "place", acme.events)
    assert refused.value is acme.refusal
    assert "pin" not in acme.events


@pytest.mark.asyncio
async def test_a_lost_claim_is_never_sent(acme):
    acme.lost = True
    with pytest.raises(RelayRejection) as refused:
        await _relay(_grant(ACME_URL), "place", acme.events)
    assert refused.value.code == RelayError.EXECUTION_REQUIRED
    assert acme.events == ["policy", "authorize", "pin", "claim"]
