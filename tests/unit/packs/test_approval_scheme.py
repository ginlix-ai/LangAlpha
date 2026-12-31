"""The binding clamp and the approval scheme, as the connector families give them.

A family's groups say which paths their tools may take, and one running
family may say whether a governed call asks the user first. With no pack
running there is neither: every tool binds by the row alone, and no row
carries an approval switch.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlsplit

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.packs import Pack, PackError, ServerPart
from src.server.models.mcp_server import catalog_row_to_response
from src.server.services import connector_families, tool_binding
from src.server.services.brokerage_capabilities import _ORDER_TOOLS
from src.packs.finance.brokerage_curation import CURATION
from src.server.services.connector_families import (
    Curation,
    GovernedAction,
    Group,
    Preset,
)
from src.server.services.tool_binding import (
    BindingInputs,
    inputs_from_row,
    resolve_plan,
    resolve_tool,
    validate_overrides,
)
from tests.conftest import create_test_app


class _Level(str):
    @property
    def value(self) -> str:
        return str(self)


class _Scheme:
    """Asks for everything in ``ask``, and refuses every change in its own words."""

    modes = ("loud", "quiet")
    REFUSAL = "made-up: the scheme says no, in its own words"

    def level_of(self, row):
        return _Level((row or {}).get("standing") or "plain")

    def approval_map(self, stored, level):
        return {mode: mode == "loud" for mode in self.modes}

    def preapproval_modes(self, stored, level):
        return frozenset({"loud"} if level == "ahead" else ())

    def refusal(self, changes, level):
        return self.REFUSAL

    def to_store(self, stored, changes):
        return dict(changes)


def _family(name, host, *, groups=(), curation=None, approvals=None):
    class Family:
        policy_rule = ""

        async def authorize_frame(self, member, **_):
            return None

        def member_for_url(self, url):
            return host if urlsplit(url or "").hostname == host else None

        def presets(self):
            return {host: Preset(name=host, label=host, url=f"https://{host}/mcp", description="")}

        def groups(self):
            return groups

        def curation(self, member):
            return curation if member == host else None

    family = Family()
    family.name = name
    family.approvals = approvals
    return family


def _pack(name, *families) -> Pack:
    return Pack(name=name, server=ServerPart(connector_families=lambda: families))


@pytest.fixture
def made_up(deploy):
    def _load(*made: Pack, running: int) -> None:
        deploy(*(p.name for p in made[:running]), on_disk=made)

    return _load


def test_two_running_families_giving_an_approval_scheme_are_refused(made_up):
    made_up(
        _pack("one", _family("x", "a.test", approvals=_Scheme())),
        _pack("two", _family("y", "b.test", approvals=_Scheme())),
        running=2,
    )
    with pytest.raises(PackError, match="'x' and 'y' both give an approval scheme"):
        connector_families.registry()


def test_a_scheme_in_a_pack_that_does_not_run_is_not_counted(made_up):
    scheme = _Scheme()
    made_up(
        _pack("one", _family("x", "a.test", approvals=scheme)),
        _pack("two", _family("y", "b.test", approvals=_Scheme())),
        running=1,
    )
    assert connector_families.approval_scheme() is scheme


#: Every tool name finance curates, governs or has never seen, at every
#: brokerage name and at a server that is none.
_TOOLS = sorted(
    {t for groups in CURATION.values() for tools in groups.values() for t in tools}
    | {"a_tool_added_later"}
)
_MEMBERS = [*sorted(CURATION), "custom_server", None]


@pytest.mark.usefixtures("without_finance")
class TestWithNoPack:
    def test_every_tool_binds_by_the_row_alone(self):
        for member in _MEMBERS:
            for tool in _TOOLS:
                plain = resolve_tool(member, tool, BindingInputs())
                assert (plain.binding, plain.source, plain.allowed, plain.order) == (
                    "computer", "default", tool_binding.ALL_BINDINGS, None
                )
                for path in ("computer", "direct", "both"):
                    asked = resolve_tool(member, tool, BindingInputs(overrides={tool: path}))
                    assert (asked.binding, asked.source) == (path, "override")
                    assert validate_overrides(member, {tool: path}) is None
                    assert not asked.approval
                preset = resolve_tool(member, tool, BindingInputs(preset="computer_only"))
                assert (preset.binding, preset.source) == ("computer", "preset")
                stdio = resolve_tool(
                    member, tool, BindingInputs(overrides={tool: "direct"}, relayable=False)
                )
                assert (stdio.binding, stdio.source) == ("computer", "policy")

    def test_a_plan_covers_only_what_the_row_names(self):
        for member in _MEMBERS:
            plan = resolve_plan(member, ("trading", "account"), BindingInputs())
            assert plan.by_tool == {} and plan.trading is None

    def test_no_approval_is_asked_for_or_stored(self):
        row = {
            "name": "srv",
            "transport": "http",
            "url": "https://example.com/mcp",
            "order_approval": {"live": True, "paper": True},
            "trading_level": "autonomous",
            "trading_agreement_version": 1,
            "plugin_name": None,
            "plugin_enabled": None,
        }
        inputs = inputs_from_row(row)
        assert inputs.order_approval == {} and inputs.trading is None
        assert BindingInputs().order_approval == {} and BindingInputs().trading is None
        assert tool_binding.order_approval_map({"live": True}) == {}
        assert tool_binding.order_approval_refusal({"live": False}, None) is None
        assert tool_binding.order_approval_to_store(True, {"live": True}) == {}
        for vendor, tools in _ORDER_TOOLS.items():
            for tool in tools:
                assert tool_binding.order_policy(
                    vendor, tool, order_approval=inputs.order_approval
                ) is None
        echoed = catalog_row_to_response(row).model_dump(mode="json")
        assert echoed["order_approval"] == {} and echoed["trading_permission"] is None
        assert connector_families.approval_modes("moomoo") == ()


_HOST = "made.test"
_GROUPS = (
    Group(key="pinned", order=1, default_binding="direct", allowed_bindings=frozenset({"direct"})),
    Group(key="open", order=2),
)
_CURATED = Curation(
    tools={"pinned": ("pinned_read", "act"), "open": ("open_read",)},
    actions={"act": GovernedAction(action="do", mode="loud")},
)


@pytest.fixture
def made_up_family(made_up):
    scheme = _Scheme()
    made_up(
        _pack("made", _family("made", _HOST, groups=_GROUPS, curation=_CURATED, approvals=scheme)),
        running=1,
    )
    return scheme


@pytest.mark.usefixtures("made_up_family")
class TestAMadeUpGroup:
    def test_its_allowed_bindings_clamp_a_preset_and_an_override(self):
        for inputs in (
            BindingInputs(preset="computer_only"),
            BindingInputs(overrides={"pinned_read": "computer"}),
            BindingInputs(overrides={"pinned_read": "both"}),
        ):
            got = resolve_tool(_HOST, "pinned_read", inputs)
            assert (got.binding, got.source, got.allowed) == (
                "direct", "policy", frozenset({"direct"})
            )
        assert "can only be bound as a direct tool call" in validate_overrides(
            _HOST, {"pinned_read": "computer"}
        )
        assert tool_binding.strip_disallowed_overrides(_HOST, {"pinned_read": "computer"}) == {}
        # A wider group still leaves the row the choice.
        assert resolve_tool(_HOST, "open_read", BindingInputs(preset="computer_only")).source == "preset"

    def test_its_governed_tool_is_direct_and_asks_as_the_scheme_says(self):
        got = resolve_tool(_HOST, "act", inputs_from_row({"transport": "http"}))
        assert (got.binding, got.source) == ("direct", "policy")
        assert tool_binding.order_payload(got.order) == {"action": "do", "mode": "loud"}
        assert got.approval is True
        assert connector_families.approval_modes(_HOST) == ("loud",)

    @pytest.mark.parametrize("standing", ["plain", "ahead"])
    def test_something_approved_ahead_can_answer_only_where_the_scheme_says(self, standing):
        got = resolve_tool(
            _HOST, "act", inputs_from_row({"transport": "http", "standing": standing})
        )
        assert got.approval is True
        assert got.order.preapproval is (standing == "ahead")


@pytest_asyncio.fixture
async def client():
    from src.server.app.mcp_catalog import router

    async with AsyncClient(
        transport=ASGITransport(app=create_test_app(router)), base_url="http://test"
    ) as c:
        yield c


@asynccontextmanager
async def _binding_write(row):
    @asynccontextmanager
    async def _txn():
        yield None

    db = MagicMock(name="db")
    db.transaction = _txn

    @asynccontextmanager
    async def _connection():
        yield db

    update = AsyncMock(side_effect=lambda *a, updates, **k: {**row, **updates})
    with (
        patch("src.server.app.mcp_catalog.get_catalog_server", new=AsyncMock(return_value=row)),
        patch("src.server.app.mcp_catalog.update_catalog_server", new=update),
        patch("src.server.database.egress_grants.lock_user_egress_state", new=AsyncMock()),
        patch("src.server.app.mcp_catalog.get_connection", new=AsyncMock(return_value=None)),
        patch("src.server.app.mcp_catalog.get_db_connection", new=_connection),
        patch(
            "src.server.database.egress_grants.apply_binding_to_active_header_grants",
            new=AsyncMock(),
        ),
        patch("src.server.services.mcp_catalog_view._oauth_by_server", new=AsyncMock(return_value={})),
    ):
        yield update


@pytest.mark.asyncio
@pytest.mark.usefixtures("made_up_family")
async def test_a_made_up_schemes_refusal_reaches_the_caller_unchanged(client):
    row = {"name": "made", "transport": "http", "url": f"https://{_HOST}/mcp", "tool_binding": {}}
    async with _binding_write(row) as update:
        resp = await client.patch(
            "/api/v1/mcp/servers/made/binding", json={"order_approval": {"live": True}}
        )
    assert resp.status_code == 422
    assert resp.json()["detail"] == _Scheme.REFUSAL
    update.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.usefixtures("without_finance")
async def test_with_no_pack_an_approval_change_is_nothing_to_change(client):
    row = {"name": "srv", "transport": "http", "url": "https://example.com/mcp", "tool_binding": {}}
    async with _binding_write(row) as update:
        resp = await client.patch(
            "/api/v1/mcp/servers/srv/binding", json={"order_approval": {"live": True}}
        )
    assert resp.status_code == 422
    assert resp.json()["detail"] == "nothing to change"
    update.assert_not_awaited()
