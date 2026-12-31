"""Three things a pack tells the server: the artifact keys a share drops, the
setup step's changed settings, and the words for what its automations wait
on."""

from __future__ import annotations

import pytest

import src.packs as packs
from src.packs import Pack, PackError, ServerPart
from src.packs.finance.order_governance import RECEIPT_KEY
from src.packs.finance.pack import PACK as FINANCE
from src.packs.finance.trading_plan_gate import PLAN_KEY, PROPOSE
from src.server.services.automations.file import _next_run
from src.server.services.share_redaction import ShareRedaction

# ---------------------------------------------------------------------------
# Private artifact keys
# ---------------------------------------------------------------------------


def test_finance_spells_its_private_keys_as_their_writers_do():
    assert FINANCE.server.private_artifact_keys == (RECEIPT_KEY, PLAN_KEY)
    assert FINANCE.server.private_tools == (PROPOSE,)


@pytest.mark.parametrize("running", [("finance",), ()])
def test_a_plan_lost_before_its_card_shows_no_account(deploy, running):
    """The run died between the call and the approval that would mark it."""
    deploy(*running)
    call = {"id": "c1", "name": PROPOSE, "args": {"account": "1234567"}}
    data = {"id": "m1", "tool_calls": [call]}
    red = ShareRedaction([{"event": "tool_calls", "data": data}])
    assert red.event("tool_calls", data)["tool_calls"] == [{**call, "args": {}}]
    # An answer that carries no key, such as an error of the tool runner's own.
    answer = red.event("tool_call_result", {"tool_call_id": "c1", "content": "account 1234567"})
    assert answer["content"] == ""


def _keeps(name: str, *keys: str) -> Pack:
    return Pack(name=name, server=ServerPart(private_artifact_keys=keys))


def _shared(artifact: dict) -> tuple[dict, dict]:
    """The call and its answer as a share shows them."""
    events = [
        {"event": "tool_calls", "data": {"id": "m1", "tool_calls": [{"id": "c1", "name": "Read", "args": {"p": 1}}]}},
        {"event": "tool_call_result", "data": {"tool_call_id": "c1", "content": "text", "artifact": artifact}},
    ]
    red = ShareRedaction(events)
    return red.event("tool_calls", events[0]["data"]), red.event("tool_call_result", events[1]["data"])


@pytest.mark.parametrize("running", [("finance",), ()])
def test_the_receipt_stays_private_whether_or_not_finance_runs(deploy, running):
    deploy(*running)
    assert packs.private_artifact_keys() == {RECEIPT_KEY, PLAN_KEY}
    call, answer = _shared({"type": "x", RECEIPT_KEY: {"attempt_id": "a"}})
    assert call["tool_calls"][0]["args"] == {}
    assert answer == {"tool_call_id": "c1", "content": "", "artifact": {"type": "x"}}


def test_with_no_pack_on_disk_only_the_servers_own_key_is_dropped(deploy):
    deploy(on_disk=())
    assert packs.private_artifact_keys() == frozenset()
    call, answer = _shared({"order_receipt": 1, "provenance": 2})
    assert call["tool_calls"][0]["args"] == {"p": 1}
    assert answer == {"tool_call_id": "c1", "content": "text", "artifact": {"order_receipt": 1}}


@pytest.mark.parametrize("running", [("vault",), ()])
def test_a_packs_key_is_dropped_whether_or_not_it_runs(deploy, running):
    deploy(*running, on_disk=(_keeps("vault", "secret"), Pack(name="bare")))
    call, answer = _shared({"secret": 1, "shown": 2})
    assert call["tool_calls"][0]["args"] == {}
    assert answer == {"tool_call_id": "c1", "content": "", "artifact": {"shown": 2}}


@pytest.mark.parametrize("running", [("one", "two"), ("one",), ()])
def test_two_packs_on_disk_keeping_one_key_are_refused(deploy, running):
    with pytest.raises(PackError, match="'one' and 'two' both declare the private artifact key 'k'"):
        deploy(*running, on_disk=(_keeps("one", "k"), _keeps("two", "k")))


# ---------------------------------------------------------------------------
# Settings changed
# ---------------------------------------------------------------------------


@pytest.fixture
def data_resets(monkeypatch) -> list[str]:
    """Finance's data client resets, replaced where they are defined."""
    calls: list[str] = []

    def recorder(name):
        async def _call():
            calls.append(name)

        return _call

    monkeypatch.setattr("src.data_client.fmp.replace_fmp_client", recorder("replace_fmp_client"))
    monkeypatch.setattr("src.data_client.registry.reset_data_providers", recorder("reset_data_providers"))
    return calls


@pytest.mark.asyncio
async def test_finance_rebuilds_its_data_clients_when_the_data_key_changes(deploy, data_resets):
    deploy("finance")
    await packs.settings_changed(frozenset({"TAVILY_API_KEY"}))
    assert data_resets == []
    await packs.settings_changed(frozenset({"TAVILY_API_KEY", "FMP_API_KEY"}))
    assert data_resets == ["replace_fmp_client", "reset_data_providers"]


@pytest.mark.asyncio
async def test_without_finance_a_changed_data_key_resets_nothing(deploy, data_resets):
    deploy()
    await packs.settings_changed(frozenset({"FMP_API_KEY"}))
    assert data_resets == []


@pytest.mark.asyncio
async def test_the_running_packs_are_told_in_pack_order(deploy):
    told: list = []

    def _told(name: str) -> Pack:
        async def tell(changed):
            told.append((name, changed))

        return Pack(name=name, server=ServerPart(settings_changed=tell))

    deploy("b", "a", on_disk=(_told("a"), _told("b"), _told("away")))
    await packs.settings_changed(frozenset({"K"}))
    assert told == [("b", {"K"}), ("a", {"K"})]


# ---------------------------------------------------------------------------
# Automation text
# ---------------------------------------------------------------------------


def _price(symbol: str, **extra) -> dict:
    return {
        "status": "active",
        "trigger_type": "price",
        "trigger_config": {"symbol": symbol, "conditions": [{"type": "price_above", "value": 1}], **extra},
    }


def test_finance_words_a_price_automation_by_its_feed(deploy):
    deploy("finance")
    assert _next_run(_price("AAPL")) == "; watching AAPL as a US stock"
    assert _next_run(_price("SPX", market="index")) == "; watching SPX as a US index"
    assert _next_run(_price("ZCUSX")) == "; watching ZCUSX as a commodity future"
    assert _next_run({**_price("AAPL"), "trigger_config": {"symbol": "AAPL"}}) == ""
    assert packs.automation_text("cron", None) is None


def test_without_finance_a_price_automation_reads_as_any_other(deploy):
    deploy()
    assert packs.automation_text("price", _price("AAPL")["trigger_config"]) is None
    assert _next_run(_price("AAPL")) == ""
    assert _next_run({**_price("AAPL"), "next_run_at": "2026-12-01T09:00:00+00:00", "timezone": "UTC"}) == (
        "; next run 2026-12-01T09:00:00+00:00"
    )


def test_only_the_pack_declaring_a_type_is_asked_about_it(deploy):
    asked: list = []

    def _words(name: str, trigger: str) -> Pack:
        def word(trigger_type, config):
            asked.append((name, trigger_type, config))
            return f"{name} waits"

        return Pack(name=name, server=ServerPart(automation_triggers=(trigger,), automation_text=word))

    silent = Pack(name="silent", server=ServerPart(automation_triggers=("ebb",)))
    deploy("moon", "tide", "silent", on_disk=(_words("moon", "moon"), _words("tide", "tide"), silent))
    assert packs.automation_text("tide", {"at": 1}) == "tide waits"
    assert asked == [("tide", "tide", {"at": 1})]
    assert packs.automation_text("ebb", {}) is None
    assert packs.automation_text("cron", {}) is None
    assert asked == [("tide", "tide", {"at": 1})]
