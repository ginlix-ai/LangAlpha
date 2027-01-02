"""What the capability map has to keep true for consent to mean anything.

Deliberately not a count of the curation. A vendor publishing a new tool, or us
curating one, is ordinary and should not fail a suite. What must never drift is
the shape: a tool reachable from a group the user declined, a group nobody
declared, or a write filed where a reader belongs.
"""

import re
from dataclasses import replace
from itertools import combinations

import pytest

from src.server.services import brokerage_capabilities as capabilities
from src.server.services import brokerages
from src.server.services.brokerage_capabilities import (
    _BY_KEY,
    _ORDER_TOOLS,
    ALL_BINDINGS,
    GROUPS,
    OrderAction,
    OrderMode,
    OrderTool,
    curated,
    groups_for,
    order_tool,
    required_groups,
)
from src.packs.finance.brokerage_curation import CURATION, READS, UNCURATED
from src.server.services.brokerage_orders import ibkr, moomoo, robinhood, webull
from src.server.services.brokerages import brokerage_names

VENDORS = sorted(CURATION)


@pytest.mark.parametrize("vendor", VENDORS)
def test_no_tool_reachable_from_two_groups(vendor: str) -> None:
    """The one that would actually leak.

    A tool listed in both ``market_data`` and ``trading`` is granted by the
    former, so the trading toggle would stop meaning anything for it.
    """
    seen: dict[str, str] = {}
    for key, tools in CURATION[vendor].items():
        for tool in tools:
            assert tool not in seen, (
                f"{vendor}.{tool} is in both {seen[tool]!r} and {key!r}"
            )
            seen[tool] = key


@pytest.mark.parametrize("vendor", VENDORS)
def test_groups_are_declared_and_ordered(vendor: str) -> None:
    declared = {g.key for g in GROUPS}
    assert set(CURATION[vendor]) <= declared
    orders = [g.order for g in groups_for(vendor)]
    assert orders == sorted(orders)


def test_curation_covers_exactly_the_shipped_brokerages() -> None:
    """Both directions, and the second one is the load-bearing half.

    A map for a name nothing ships is merely dead. A shipped brokerage with no
    map is an open door: every reader treats "no curated tools" as "nothing to
    refuse", so the connector ships with an empty denial and passes the vendor's
    order tools to the agent whatever the user picked. Adding a brokerage and
    forgetting its curation is one commit, which is why the omission has to fail
    here rather than at the relay.
    """
    assert set(CURATION) == brokerage_names()


@pytest.mark.parametrize("vendor", VENDORS)
def test_granting_everything_is_the_whole_curation(vendor: str) -> None:
    every = curated(vendor).tools_for(curated(vendor).group_keys())
    assert every == frozenset().union(*CURATION[vendor].values())


@pytest.mark.parametrize("vendor", VENDORS)
def test_granting_nothing_permits_nothing(vendor: str) -> None:
    """Empty is a real answer, and it is not the same as None."""
    assert curated(vendor).tools_for([]) == frozenset()


def test_a_server_we_curate_nothing_for_has_no_policy() -> None:
    """None means "not ours to police", which the relay reads as no allowlist."""
    assert curated("some_users_own_server").tools_for(["market_data"]) is None


def test_a_shipped_brokerage_we_have_not_curated_yet_is_a_policy_with_no_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The window between listing a brokerage and curating it, stated honestly.

    Listing one in BROKERAGES is what puts a Connect button on it, and that
    lands before anyone has seen the vendor's tool list to group it. Nothing is
    classified, so nothing is refused: the connection carries the vendor's whole
    tool list, exactly as it would in any other client.

    The registry lookup is what still separates that from a server we hold no
    map for at all. Both block nothing, so the difference is no longer
    behavioural at the gate -- it is that this one reports a policy was computed
    (``policy_required``), and the other reports there is no policy to compute.
    Curating the brokerage is what turns the empty rule set into a real one.

    The window is staged rather than found among the shipped names. Every
    brokerage is curated today, so looking for a real one makes this pass by
    finding nothing to check, green while testing nothing at all.
    """
    shipped = brokerages.Brokerage(
        name="not_curated_yet",
        label="Not Curated Yet",
        url="https://api.example.com/mcp",
        site="example.com",
        description="A brokerage listed ahead of its curation.",
    )
    monkeypatch.setattr(
        capabilities,
        "brokerage_by_name",
        lambda name: shipped if name == shipped.name else None,
    )

    assert shipped.name not in CURATION
    assert curated(shipped.name).tools_for([]) == frozenset()
    assert curated(shipped.name).tools_for(["market_data", "trading"]) == frozenset()
    # No toggles to offer, which is what keeps the consent dialog away.
    assert curated(shipped.name).group_keys() == ()
    # And what the gate reads: nothing is classified, so nothing is refused.
    # The affirmative set being empty is why the two must not be swapped there.
    assert curated(shipped.name).denied_tools([]) == frozenset()


@pytest.mark.parametrize("vendor", sorted(UNCURATED))
def test_uncurated_tools_are_in_no_group(vendor: str) -> None:
    every = curated(vendor).tools_for(curated(vendor).group_keys())
    for tool in UNCURATED[vendor]:
        assert tool not in every


def test_the_two_tools_a_prefix_rule_misfiles() -> None:
    """Both read like reads and are not, which is why curation is by hand."""
    quotes = curated("moomoo").tools_for(["market_data"])
    assert "quote_modify_user_security" not in quotes
    assert "quote_modify_user_security" in curated("moomoo").tools_for(["watchlists"])

    # IBKR's feedback tool submits a message to the broker in the user's name.
    assert "provide_customer_feedback" in UNCURATED["ibkr"]


def test_a_tool_sits_with_the_objects_it_reads_or_changes() -> None:
    """Saved things are granted as a whole: reading an alert and changing one
    are one switch, and a chart's indicators and drawings go with its layout."""
    for tool in ("get_alert_log", "mark_alerts_read", "update_alert"):
        assert curated("robinhood").group_of_tool(tool) == "alerts"
    for tool in (
        "get_legend_layouts",
        "set_legend_chart_settings",
        "add_legend_indicator",
        "delete_legend_drawing",
        "update_legend_custom_indicator",
    ):
        assert curated("robinhood").group_of_tool(tool) == "charts"
    # A whole combo order in, the margin it would use out: a what-if, which the
    # single-leg capacity read beside it is not.
    assert curated("moomoo").group_of_tool("account_combo_trading_info") == "order_preview"
    assert curated("moomoo").group_of_tool("account_trading_info") == "account"
    # Today's paper orders: ungrouped, it passed a connection that declined
    # paper trading and stayed a sandbox wrapper beside the direct paper reads.
    assert curated("moomoo").group_of_tool("sim_trade_order_list") == "paper_trading"


def test_bank_and_card_activity_is_refused_until_it_is_chosen() -> None:
    """A connection made before the group existed stored every other group, and
    none of them reaches the user's spending."""
    banking = {
        "get_bank_accounts",
        "get_banking_transactions",
        "get_credit_card_account",
        "get_credit_transactions",
    }
    before = [k for k in curated("robinhood").group_keys() if k != "banking"]
    assert banking <= curated("robinhood").denied_tools(before)
    assert not banking & curated("robinhood").denied_tools(["banking"])
    # Off until chosen, with live orders the only other one that is.
    off = [g.key for g in groups_for("robinhood") if not g.default_on]
    assert off == ["banking", "trading"]


def test_placing_an_order_takes_the_trading_group() -> None:
    for vendor, tool in (
        ("moomoo", "trading_order_place"),
        ("robinhood", "place_equity_order"),
        # Crypto rides the same rung as equity: the group answers what the
        # action costs, not what it trades.
        ("robinhood", "place_crypto_order"),
        ("ibkr", "submit_order"),
        # It releases a submit, a modify or a cancel to the market.
        ("ibkr", "answer_order_question"),
    ):
        without = [k for k in curated(vendor).group_keys() if k != "trading"]
        assert tool not in curated(vendor).tools_for(without)
        assert tool in curated(vendor).tools_for(["account", "trading"])


def test_a_broker_whose_order_tools_we_hold_back_is_never_asked_about_trading() -> None:
    """Every Webull order tool stages, so the live toggle would grant nothing
    and would read as though it did."""
    assert "trading" not in curated("webull").group_keys()


def test_ibkr_offers_live_orders_beside_its_staged_ones() -> None:
    """IBKR's live tools read back through ``get_order_status``, in account,
    so they file under the gated live rung with account access beside them."""
    assert {"staged_orders", "trading"} <= set(curated("ibkr").group_keys())
    assert required_groups("ibkr", "trading") == ("account",)
    for tool in ("submit_order", "modify_order", "cancel_order", "answer_order_question"):
        assert curated("ibkr").group_of_tool(tool) == "trading"
        assert not curated("ibkr").is_always_denied(tool)
    assert UNCURATED["ibkr"] == ("provide_customer_feedback",)


def test_webull_stops_at_staged() -> None:
    """The vendor's line, not our reading of a tool list.

    Every Webull order tool writes an instruction a person sends from Webull's
    own client, so the one rung it has is staged, and every order tool it
    publishes is a staged one.
    """
    rungs = {g.key for g in GROUPS if g.rung}
    assert rungs & set(curated("webull").group_keys()) == {"staged_orders"}


@pytest.mark.parametrize("vendor", VENDORS)
def test_a_tool_no_group_names_is_never_denied(vendor: str) -> None:
    """The headline of the policy: regulate the known, do not block the unknown.

    Stated against a name the vendor has not published, which is what a tool
    added between our releases looks like to this map.
    """
    for granted in ([], list(curated(vendor).group_keys())):
        assert "a_tool_the_vendor_added_later" not in curated(vendor).denied_tools(granted)


@pytest.mark.parametrize("vendor", VENDORS)
def test_denial_is_the_complement_of_the_grant(vendor: str) -> None:
    """Every curated tool is on exactly one side of the line, for any grant.

    UNCURATED sits outside that split on purpose: it is in neither the grant nor
    the curation, and is denied regardless, so it is excluded before comparing.
    """
    classified = frozenset().union(*CURATION[vendor].values())
    uncurated = frozenset(UNCURATED.get(vendor, ()))
    for granted in ([], ["market_data"], list(curated(vendor).group_keys())):
        allowed = curated(vendor).tools_for(granted)
        refused = curated(vendor).denied_tools(granted) - uncurated
        assert allowed & refused == frozenset()
        assert allowed | refused == classified


@pytest.mark.parametrize("vendor", VENDORS)
def test_granting_everything_denies_only_what_we_set_aside(vendor: str) -> None:
    """A tool in no group passes: a vendor's new one is not refused until we
    ship. UNCURATED is the opposite case, read and deliberately kept away, so
    it has to be denied explicitly or the list that exists to block a tool
    lets it through.
    """
    assert curated(vendor).denied_tools(curated(vendor).group_keys()) == frozenset(
        UNCURATED.get(vendor, ())
    )


def test_a_server_we_curate_nothing_for_has_no_denial() -> None:
    """None, not empty: the relay reads it as no policy, same as before."""
    assert curated("some_users_own_server").denied_tools(["market_data"]) is None


def test_declining_trading_still_refuses_the_tools_that_place_orders() -> None:
    """What the inversion must not have cost."""
    for vendor, tool in (
        ("moomoo", "trading_order_place"),
        ("robinhood", "place_equity_order"),
        ("robinhood", "place_crypto_order"),
        ("ibkr", "submit_order"),
    ):
        without = [k for k in curated(vendor).group_keys() if k != "trading"]
        assert tool in curated(vendor).denied_tools(without)
        assert tool not in curated(vendor).denied_tools(curated(vendor).group_keys())


@pytest.mark.parametrize("vendor", ["ibkr", "moomoo", "robinhood"])
def test_live_orders_stored_without_account_access_are_not_in_force(
    vendor: str,
) -> None:
    """A grant stored before the two were linked narrows, it never widens: the
    order tools are refused, and account access stays declined."""
    stored = ["market_data", "trading"]

    assert curated(vendor).effective_capabilities(stored) == ("market_data",)
    denied = curated(vendor).denied_tools(stored)
    assert set(CURATION[vendor]["trading"]) <= denied
    assert set(CURATION[vendor]["account"]) <= denied
    assert curated(vendor).effective_capabilities(["trading", "account"]) == (
        "trading",
        "account",
    )


def test_a_requirement_names_another_declared_group() -> None:
    for group in GROUPS:
        for key in group.requires:
            assert key in _BY_KEY and key != group.key, group.key
    assert required_groups("moomoo", "trading") == ("account",)
    assert required_groups(None, "trading") == ()


def test_the_catalog_annotation_reads_a_name_the_way_the_relay_does() -> None:
    """The display and the enforcement have to name the same tool.

    Discovery returns the vendor's spelling, and the relay and the workspace
    filter compare it folded. Annotating on the exact bytes instead let a
    recased or padded name be refused per call and stripped from the composite
    while the detail view still reported it as unclassified, which the client
    draws as callable.
    """
    assert curated("moomoo").group_of_tool(" Trading_Order_Place ") == "trading"
    assert curated("ibkr").is_always_denied("Provide_Customer_Feedback\u00a0") is True
    # Folding widens what matches; it must not invent a match.
    assert curated("moomoo").group_of_tool("trading_order_place_v2") is None
    assert curated("ibkr").is_always_denied("provide_customer_feedback_v2") is False


def test_a_groups_default_path_is_always_one_it_allows() -> None:
    """The resolver clamps to the default, so a default outside the allowed
    set would leave a group nothing can resolve; the constructor refuses it."""
    for group in GROUPS:
        assert group.default_binding in group.allowed_bindings, group.key
    with pytest.raises(ValueError):
        replace(_BY_KEY["trading"], default_binding="computer")


def test_only_live_orders_are_held_to_one_path() -> None:
    """``tone`` says how to draw the row; the binding policy is its own field
    so a restyle cannot change what a tool is allowed to be."""
    restricted = {g.key: g for g in GROUPS if g.allowed_bindings != ALL_BINDINGS}
    assert set(restricted) == {"trading"}
    assert restricted["trading"].allowed_bindings == frozenset({"direct"})
    assert restricted["trading"].default_binding == "direct"
    assert _BY_KEY["paper_trading"].default_binding == "direct"
    assert all(
        g.default_binding == "computer"
        for g in GROUPS
        if g.key not in ("trading", "paper_trading")
    )


@pytest.mark.parametrize("vendor", sorted(_ORDER_TOOLS))
def test_every_order_tool_is_curated_under_a_rung(vendor: str) -> None:
    """The two maps have to describe the same tool.

    A name in the order map that no group carries is a tool consent cannot
    reach and the relay refuses, so the pin would be enforcing a path to
    nowhere. A name filed under a group that is not a rung is worse: the badge
    on the row and the switch in the consent dialog would read as an ordinary
    read while the tool moves money.
    """
    classified = CURATION[vendor]
    for tool in _ORDER_TOOLS[vendor]:
        key = curated(vendor).group_of_tool(tool)
        assert key is not None, f"{vendor}.{tool} is in no capability group"
        assert tool in classified[key]
        assert _BY_KEY[key].rung, f"{vendor}.{tool} is filed under {key!r}"


@pytest.mark.parametrize("vendor", VENDORS)
def test_the_order_map_is_read_folded_like_every_other_gate(vendor: str) -> None:
    for tool in _ORDER_TOOLS.get(vendor, ()):
        assert order_tool(vendor, f" {tool.upper()} ") is not None
    assert order_tool(vendor, "no_such_tool") is None
    assert order_tool(None, "trading_order_place") is None


def _status_reads(vendor: str, tool: str, entry: OrderTool) -> tuple[str, ...]:
    """The reads a vendor's adapter settles an order of this kind with."""
    if vendor == "moomoo":
        return ({OrderMode.LIVE: moomoo.LIVE_HISTORY, OrderMode.PAPER: moomoo.PAPER_HISTORY}[
            entry.mode
        ],)
    if vendor == "robinhood":
        # Any of them can wait on the customer's approval instead, which only
        # the approvals read settles.
        if tool == robinhood.DECLINE:
            return (robinhood.APPROVALS_READ,)
        if tool in (robinhood.ADVANCED_PLACE, robinhood.ADVANCED_CANCEL):
            return (robinhood.ADVANCED_READ, robinhood.APPROVALS_READ)
        if entry.asset_class == "crypto":
            # A crypto approval names its account by the number the approvals
            # read does not take, so the accounts read comes first.
            return (
                robinhood._STATUS_TOOLS["crypto"][0],
                robinhood.ACCOUNTS_READ,
                robinhood.APPROVALS_READ,
            )
        return (robinhood._STATUS_TOOLS[entry.asset_class][0], robinhood.APPROVALS_READ)
    if vendor == "ibkr":
        return ({OrderMode.LIVE: ibkr.ORDER_STATUS, OrderMode.STAGED: ibkr.LIST_INSTRUCTIONS}[
            entry.mode
        ],)
    if vendor == "webull":
        return (webull.LIST_PENDING,)
    raise AssertionError(f"name the read {vendor}'s adapter settles an order with")


@pytest.mark.parametrize("vendor", sorted(_ORDER_TOOLS))
def test_no_grant_passes_an_order_it_cannot_settle(vendor: str) -> None:
    """Reconciliation reads an order's status through the relay under the same
    grant, so a grant that passes an order tool must pass the read that settles
    it, or the attempt stays unsettled for good. Every subset is checked, not
    only those the consent write accepts, because older stored grants remain."""
    keys = curated(vendor).group_keys()
    for size in range(len(keys) + 1):
        for granted in combinations(keys, size):
            denied = curated(vendor).denied_tools(granted)
            for tool, entry in _ORDER_TOOLS[vendor].items():
                for read in _status_reads(vendor, tool, entry):
                    assert tool in denied or read not in denied, (
                        f"{vendor} granting {granted} passes {tool} but refuses {read}"
                    )


def test_robinhood_advanced_orders_and_approvals_are_gated_orders():
    """Placing or cancelling an advanced order and declining a pending trade
    approval are live order actions behind the gate; the reads beside them are
    account reads, and an advanced order's review places nothing."""
    assert order_tool("robinhood", "place_advanced_order") == OrderTool(
        OrderAction.PLACE, OrderMode.LIVE, "equity"
    )
    assert order_tool("robinhood", "cancel_advanced_order") == OrderTool(
        OrderAction.CANCEL, OrderMode.LIVE, "equity"
    )
    assert order_tool("robinhood", "decline_trade_approval") == OrderTool(
        OrderAction.CANCEL, OrderMode.LIVE
    )
    for tool in ("place_advanced_order", "cancel_advanced_order", "decline_trade_approval"):
        assert curated("robinhood").group_of_tool(tool) == "trading"
        assert not curated("robinhood").is_always_denied(tool)
    for tool in ("get_advanced_orders", "get_trade_approvals", "get_trade_approval_setting"):
        assert curated("robinhood").group_of_tool(tool) == "account"
    assert curated("robinhood").group_of_tool("review_advanced_order") == "order_preview"


@pytest.mark.parametrize("vendor", VENDORS)
def test_a_page_reads_no_order_tool_and_nothing_uncurated(vendor: str) -> None:
    """A page's call has nobody watching it, so a tool marked as a read must be
    one we classified, and never one that places, changes or cancels an order."""
    policy = curated(vendor)
    named = {t for tools in CURATION[vendor].values() for t in tools}
    assert set(READS.get(vendor, ())) <= named
    assert not [t for t in _ORDER_TOOLS.get(vendor, {}) if policy.reads(t)]
    assert not [t for t in UNCURATED.get(vendor, ()) if policy.reads(t)]
    assert not policy.reads("a_tool_the_vendor_added_since")


def test_what_a_page_may_read_unattended_is_named_as_a_read():
    """A tool filed under a group of reads is open to a page at once, so one
    that is not named as a read has to be looked at here first."""
    groups = {g.key for g in GROUPS if g.reads}
    open_to_pages = {t for tools in CURATION.values() for g in groups & tools.keys() for t in tools[g]}
    named = re.compile(r"(get|list|quote|account|search|crypto_account|sim_trade|run_saved)(_|$)")
    checked = {"news_search", "trading_margin_ratio", "whats_new"}
    assert {t for t in open_to_pages.union(*READS.values()) if not named.match(t)} == checked
