"""Monid at the relay: what a channel run is held at, charged and sourced as,
and the one deployment key every user's runs go out on."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.egress import monid_meter
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.jsonrpc import CanonicalRequest
from src.server.services.egress.metering import MeteredCall
from src.server.services.egress.monid_meter import MonidMeter
from src.server.services.monid.channels import parse_card

USER = "user-1"

_CARD = parse_card(
    """---
channel: reddit.search
summary: Reddit posts for a query
inputs:
  query: {type: string, required: true}
  sort: {type: string, enum: [relevance, new]}
  limit: {type: integer}
fields: [id, title]
---
Body.
""",
    stem="reddit.search",
    wiring="provider: anyapi\nendpoint: /reddit.search\nmax_cost_usd: 0.0008\n",
)


@pytest.fixture(autouse=True)
def _cards():
    with patch.object(
        monid_meter, "channel", lambda cid: _CARD if cid == _CARD.id else None
    ):
        yield


def _run(channel="reddit.search", **inputs):
    return {"channel": channel, "inputs": inputs}


# ---------------------------------------------------------------------------
# Refusals and the estimate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "arguments",
    [
        _run("twitter.firehose", query="x"),  # no such card
        _run(),  # query is required
        _run(query="NVDA", sort="hot"),  # not in the enum
        _run(query="NVDA", author="x"),  # no such input
        {"channel": "reddit.search", "inputs": ["NVDA"]},
    ],
)
def test_a_run_the_card_refuses_reaches_the_adapter_for_its_free_error(arguments):
    # The relay's refusal reads to the sandbox as "the call may have run";
    # the adapter answers these at no cost with an error the agent can act on.
    assert MonidMeter().refusal("run_channel", arguments) is None


def test_a_channel_with_no_card_is_held_at_one_micro_dollar():
    assert MonidMeter().estimate("run_channel", _run("twitter.firehose"), {}) == 1.0


def test_a_run_is_listed_as_its_channel_and_never_as_text_the_caller_made_up():
    meter = MonidMeter()
    assert meter.listed_as("run_channel", _run(query="NVDA")) == "reddit.search"
    assert meter.listed_as("run_channel", _run("twitter.firehose")) == "run_channel"
    assert meter.listed_as("run_channel", {}) == "run_channel"


def test_every_channels_site_has_a_name_in_the_usage_panel():
    """The panel lists a thread's channels by site, the id's first part, and
    shows the bare id for one with no name."""
    from src.server.services.monid.channels import channels

    sites = {cid.split(".")[0] for cid in channels()}
    locales = Path(__file__).parents[4] / "web/src/locales/chatView"
    for locale in ("en-US", "zh-CN"):
        copy = json.loads((locales / f"{locale}.json").read_text())
        assert sites <= set(copy["chat"]["usagePanel"]["dataChannels"]), locale


def test_a_run_the_card_takes_passes():
    assert MonidMeter().refusal("run_channel", _run(query="NVDA", sort="new")) is None


def test_any_other_tool_is_paid_and_refused_as_unpriced():
    meter = MonidMeter()

    assert meter.is_paid("read_run")
    refusal = meter.refusal("read_run", {})
    assert refusal is not None and refusal.code is RelayError.TOOL_BLOCKED


def test_a_run_is_held_at_its_cards_cap_in_micro_dollars():
    assert MonidMeter().estimate("run_channel", _run(query="NVDA"), {}) == 800.0


# ---------------------------------------------------------------------------
# Charges and sources
# ---------------------------------------------------------------------------


_SUCCESS = {
    "channel": "reddit.search",
    "data": [{"id": "1", "title": "NVDA"}],
    "count": 1,
    "as_of": "2026-12-17T00:00:00Z",
    "source": "anyapi",
    "next": None,
    "cost_micro_usd": 330,
}
_CHARGED_FAILURE = {
    "channel": "reddit.search",
    "error": "upstream_failed",
    "detail": "provider 500",
    "data": None,
    "count": 0,
    "next": None,
    "cost_micro_usd": 120,
}
_FREE_FAILURE = {**_CHARGED_FAILURE, "error": "bad_input", "cost_micro_usd": 0}


@pytest.mark.parametrize(
    ("result", "credits"),
    [(_SUCCESS, 330), (_CHARGED_FAILURE, 120), (_FREE_FAILURE, 0)],
)
def test_a_run_is_charged_what_monid_charged_failure_or_not(result, credits):
    charge = MonidMeter().charge("run_channel", _run(query="NVDA"), result)

    assert charge is not None and charge.credits == credits and charge.job_ref is None


@pytest.mark.parametrize(
    "cost", [None, -1, float("nan"), float("inf"), True, "330", 10**400]
)
def test_an_unreadable_cost_keeps_the_estimate(cost):
    result = {**_SUCCESS, "cost_micro_usd": cost}

    assert MonidMeter().charge("run_channel", _run(query="NVDA"), result) is None


def test_a_successful_run_is_one_source_named_by_its_channel_and_inputs():
    sources, job = MonidMeter().sources(
        "run_channel",
        _run(query="NVDA", sort="new", limit=5),
        _SUCCESS,
        catalog={},
        call_cost=330,
    )

    assert job is None
    (source,) = sources
    assert source.source_type == "mcp_tool"
    assert source.identifier == "monid/reddit.search?limit=5&query=NVDA&sort=new"
    assert source.title == "Reddit posts for a query"
    assert source.provider == "Monid"
    assert json.loads(source.body) == _SUCCESS["data"]
    assert source.vendor_credits == 330
    assert source.priced(0.001).cost_credits == 0.33


def test_runs_differing_only_in_a_list_input_are_two_sources():
    card = parse_card(
        """---
channel: trends.interest
inputs:
  keywords: {type: array, required: true}
  country: {type: string}
fields: [time]
---
Body.
""",
        stem="trends.interest",
        wiring="provider: apify\nendpoint: /trends\nmax_cost_usd: 0.01\n",
    )

    def identifier(**inputs):
        with patch.object(monid_meter, "channel", lambda cid: card):
            (source,), _ = MonidMeter().sources(
                "run_channel",
                _run("trends.interest", **inputs),
                _SUCCESS,
                catalog={},
                call_cost=1,
            )
        return source.identifier, source.args

    nvda, args = identifier(keywords=["NVIDIA"], country="us")
    both, _ = identifier(keywords=["NVIDIA", "AMD"])
    long, _ = identifier(keywords=["x" * 100, "y" * 100])

    assert nvda == "monid/trends.interest?country=us&keywords=NVIDIA"
    assert both == "monid/trends.interest?keywords=NVIDIA%2CAMD"
    assert len(long) < len("monid/trends.interest?keywords=") + 130
    # One keyword holding a comma is not two keywords.
    one, _ = identifier(keywords=["NVIDIA,AMD"])
    assert one != both
    # Lists cut to the same prefix stay apart by their digest.
    other, _ = identifier(keywords=["x" * 100, "z" * 100])
    assert other != long
    # The stored args keep the list as it was sent.
    assert args == {"keywords": ["NVIDIA"], "country": "us"}


@pytest.mark.parametrize("result", [_CHARGED_FAILURE, _FREE_FAILURE])
def test_a_failed_run_has_no_source(result):
    sources, _ = MonidMeter().sources(
        "run_channel", _run(query="NVDA"), result, catalog={}, call_cost=120
    )

    assert sources == []


def _reply(payload: dict) -> bytes:
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"structuredContent": payload, "content": []},
        }
    ).encode()


def _call(arguments: dict) -> MeteredCall:
    prepared = MagicMock()
    prepared.claims.page = None
    prepared.grant = {"user_id": USER, "server_name": "monid"}
    prepared.canonical = CanonicalRequest(
        body=b"",
        method="tools/call",
        tool_name="run_channel",
        is_notification=False,
        arguments=arguments,
    )
    return MeteredCall(
        meter=MonidMeter(),
        prepared=prepared,
        hold_id=9,
        call_id="abcdef0123456789",
        thread_id=None,
        catalog={},
        estimate=800.0,
        price=0.001,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "credits", "staged"),
    [(_SUCCESS, 330, True), (_CHARGED_FAILURE, 120, False), (_FREE_FAILURE, 0, False)],
)
async def test_a_reply_settles_at_its_reported_cost(result, credits, staged):
    """A free failure settles at 0, which the ledger drops as costing nothing."""
    call = _call(_run(query="NVDA"))
    call.dispatch.status = 200
    call.observe(_reply(result))
    settle, stage = AsyncMock(), AsyncMock()
    with (
        patch("src.server.services.egress.metering.settle_call", new=settle),
        patch("src.server.services.egress.metering.stage", new=stage),
    ):
        await call.finish(200, complete=True)

    settle.assert_awaited_once_with(USER, 9, credits=credits, job_ref=None, price=0.001, page_limit=None)
    assert stage.await_count == (1 if staged else 0)
    if staged:
        (source,) = stage.await_args.kwargs["sources"]
        assert source.cost_credits == 0.33


# ---------------------------------------------------------------------------
# The shared deployment key
# ---------------------------------------------------------------------------


def _kind():
    from src.server.builtin.mcp import _credential_kinds

    return _credential_kinds()["monid_account"]


@pytest.mark.asyncio
async def test_every_user_sends_the_deployments_key(monkeypatch):
    from src.server.services.egress.builtin_parts import Caller

    monkeypatch.setenv("MONID_API_KEY", "monid-key-1")
    kind = _kind()
    caller = Caller(
        user_id=USER, computer_id=None, server_name="monid", tool_name="run_channel"
    )

    credential = await kind.credential_for(caller)

    assert credential.headers == {"authorization": "Bearer monid-key-1"}
    assert kind.account.meter.vendor == "monid" and kind.account.terms_url is None
    # Saved by the setup step after boot: read at each call.
    monkeypatch.setenv("MONID_API_KEY", "monid-key-2")
    assert (await kind.credential_for(caller)).headers[
        "authorization"
    ] == "Bearer monid-key-2"


@pytest.mark.asyncio
async def test_with_no_key_a_call_is_refused_unavailable(monkeypatch):
    from src.server.services.egress.builtin_parts import Caller

    monkeypatch.delenv("MONID_API_KEY", raising=False)
    caller = Caller(
        user_id=USER, computer_id=None, server_name="monid", tool_name="run_channel"
    )

    with pytest.raises(RelayRejection) as refused:
        await _kind().credential_for(caller)

    assert refused.value.code is RelayError.CREDENTIAL_UNAVAILABLE


@pytest.mark.parametrize(
    ("key", "cards", "configured"),
    [
        ("k", {"reddit.search": _CARD}, True),
        ("", {"reddit.search": _CARD}, False),
        ("k", {}, False),
    ],
)
def test_configured_needs_the_key_and_a_channel_card(
    monkeypatch, key, cards, configured
):
    from src.server.services.monid import channels

    monkeypatch.setenv("MONID_API_KEY", key)
    monkeypatch.setattr(channels, "channels", lambda: cards)
    kind = _kind()

    assert kind.account.configured() is configured
    assert (kind.missing() is None) is configured


@pytest.mark.asyncio
async def test_a_shared_account_creates_nothing_and_replaces_nothing():
    account = _kind().account

    assert await account.provision(USER) is None
    assert await account.recheck_key(USER) is None
