"""Monid's channels as the relay meters them.

The agent reaches Monid through one tool, ``run_channel(channel, inputs)``,
on the adapter in front of Monid's REST API. A channel is a card in the
``alt-data`` skill (``services/monid/channels.py``), and the cards are the
allowlist: the adapter runs only a channel with a card, with the inputs it
lists, and answers anything else as a free ``error`` result.

The vendor unit is one micro-dollar of Monid's charge. A call is held at its
card's ``max_cost_usd``, or at what the user has left when that is less
(``ceiling_header``): the relay sends the adapter the hold, which passes the
lower of it and the card's cap to Monid as the run's ``maxCost``. Monid
refuses a run whose estimate is above it; a per-result or metered endpoint
is estimated at the results its inputs allow, is billed for what it
delivered, and can end above. The call settles at the ``cost_micro_usd``
the adapter's reply carries, never above the hold, which is never above the
card's cap: the user was admitted for it, so the relay bills a report over
it at the hold and logs it (``MeteredCall``). The adapter answers every
failure as a normal result with an ``error`` and the cost Monid charged for
it, 0 when it charged nothing, so a failure is charged what it cost and a
free one settles free. A null cost is one the adapter could not learn, and
settles at the hold.

A successful run is one ``mcp_tool`` source named by its channel and inputs
(a list of scalars joined), its body the records the agent read, whole
(the relay's response cap bounds a reply).
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from typing import Any

from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.metering import Charge, MeteredSource, source_naming
from src.server.services.monid.channels import channel

_RUN = "run_channel"
_PROVIDER = "Monid"
#: Inputs shown in a source's identifier, so two runs of one channel (two
#: queries, two pages) stay two sources.
_IDENT_INPUTS_MAX = 6
_IDENT_LIST_CHARS = 120


def _cost(value: Any) -> float | None:
    """A reported cost in micro-dollars, else None. A negative or non-finite
    one is unreadable and settles at the estimate: taken as is, it would
    settle the call free."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) and number >= 0 else None


def _inputs(arguments: Mapping[str, Any]) -> Mapping[str, Any]:
    inputs = arguments.get("inputs")
    return inputs if isinstance(inputs, Mapping) else {}


def _joined_lists(redacted: Mapping[str, Any] | None) -> dict[str, str]:
    """Each list of scalars in the redacted inputs as one bounded string, so
    runs that differ only in a list (trends.interest's ``keywords``) are two
    sources. Each item's ``%`` and ``,`` are escaped before the join, so
    ``["a,b"]`` and ``["a", "b"]`` stay apart, and a string cut short ends in
    a digest of the whole."""
    joined = {}
    for k, v in (redacted or {}).items():
        if not (
            isinstance(v, list)
            and v
            and all(
                isinstance(i, (str, int, float)) and not isinstance(i, bool) for i in v
            )
        ):
            continue
        text = ",".join(str(i).replace("%", "%25").replace(",", "%2C") for i in v)
        if len(text) > _IDENT_LIST_CHARS:
            digest = hashlib.sha256(text.encode()).hexdigest()[:8]
            text = f"{text[: _IDENT_LIST_CHARS - 9]}~{digest}"
        joined[k] = text
    return joined


class MonidMeter:
    vendor = "monid"
    tracking = "MonidCredits"
    label = "Monid"
    # A run's cost as Monid reports it, in US dollars to the millionth.
    unit = "Monid micro-dollars"
    # Spend not yet on any usage row, in micro-dollars: $2. The dearest card
    # is capped at $1 a run (``parse_card``), so a user with no balance to
    # check can always make at least one call while the deployment is never
    # out more than this if their next turn never comes. With a balance the
    # balance alone bounds each call.
    owed_cap = 2_000_000
    # Monid refuses a run estimated above its ``maxCost``, so the hold can be
    # what the user has left and the adapter is told it
    # (``X-Relay-Max-Cost-Micro-Usd``).
    ceiling_header = "X-Relay-Max-Cost-Micro-Usd"

    def is_paid(self, tool: str) -> bool:
        # Every tool on this server spends the deployment's key; only
        # ``run_channel`` is priced, so ``refusal`` turns the rest away.
        return True

    def refusal(self, tool: str, arguments: Mapping[str, Any]) -> RelayRejection | None:
        """Why a call is not run, or None: a tool with no price here. A
        channel with no card, or inputs its card does not take, go through to
        the adapter, which answers them as a free ``error`` result the agent
        can read and fix, rather than a relay refusal its code sees as an
        exception."""
        if tool != _RUN:
            return RelayRejection(
                403,
                RelayError.TOOL_BLOCKED,
                "the relay has no price for this tool, so it is not called on the user's account",
            )
        return None

    def listed_as(self, tool: str, arguments: Mapping[str, Any]) -> str:
        """The channel run, since every call here is ``run_channel``."""
        card = channel(arguments.get("channel"))
        return card.id if card is not None else tool

    async def load_catalog(
        self,
        tool: str,
        arguments: Mapping[str, Any],
        *,
        url: str,
        headers: Mapping[str, str],
    ) -> Mapping[str, Any]:
        # The cards ship with the image; there is nothing to read.
        return {}

    def estimate(
        self, tool: str, arguments: Mapping[str, Any], catalog: Mapping[str, Any]
    ) -> float:
        """The card's price cap in micro-dollars, at least 1 so a call
        charged at its estimate (cut short, unanswered) is never free. A
        channel with no card is held at 1: the adapter refuses it without
        calling Monid."""
        card = channel(arguments.get("channel"))
        return float(max(1, card.max_cost_micro_usd)) if card is not None else 1.0

    def charge(
        self, tool: str, arguments: Mapping[str, Any], result: Mapping[str, Any]
    ) -> Charge | None:
        cost = _cost(result.get("cost_micro_usd"))
        return None if cost is None else Charge(cost)

    def job_ref(
        self, tool: str, arguments: Mapping[str, Any], result: Mapping[str, Any]
    ) -> str | None:
        return None

    def sources(
        self,
        tool: str,
        arguments: Mapping[str, Any],
        result: Mapping[str, Any],
        *,
        catalog: Mapping[str, Any],
        call_cost: float,
    ) -> tuple[list[MeteredSource], str | None]:
        """One source for a run that returned records; none for a failure."""
        name = arguments.get("channel")
        card = channel(name)
        if card is None or result.get("error"):
            return [], None
        base = f"monid/{card.id}"
        identifier, redacted = source_naming(
            base, _inputs(arguments), shown=_IDENT_INPUTS_MAX
        )
        joined = _joined_lists(redacted)
        if joined:
            identifier, _ = source_naming(
                base, {**(redacted or {}), **joined}, shown=_IDENT_INPUTS_MAX
            )
        data = result.get("data")
        body = json.dumps(data, sort_keys=True, default=str, ensure_ascii=False)
        return [
            MeteredSource(
                source_type="mcp_tool",
                identifier=identifier,
                body=body,
                title=card.summary or card.id,
                provider=_PROVIDER,
                args=redacted,
                vendor_credits=call_cost,
            )
        ], None
