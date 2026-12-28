"""Fast mode on a model whose provider serves its fast speed under another id
(``fast`` in models.json): which id a turn calls, and who may."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.llms.client_copy import at_standard_speed, runs_fast_id, standard_model_id
from src.llms.llm import LLM, create_llm, create_llm_from_custom
from src.server.services.llm import clients
from src.server.services.policy import ALLOW_ALL

MODEL = "deepseek-v4.1-flash-fireworks"
STANDARD = "accounts/fireworks/models/deepseek-v4p1-flash-1214"
FAST = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-ultrafast"
ONE_SPEED = "glm-5.4-fireworks"
PLAN_MODEL = "deepseek-v4.1-flash-nexus"
TIER_MODEL = "gpt-6.1-terra-oauth"


@pytest.fixture
def ladder(monkeypatch):
    """The real ladder over one stored key, or none, and a plan of ``tier``."""
    state = SimpleNamespace(key=None, holder="fireworks", asked=[], tier=0)

    async def _keys(user_id, slugs):
        return {state.holder: state.key} if state.key and state.holder in slugs else {}

    async def _tier(user_id, recheck=False):
        state.asked.append(user_id)
        return state.tier

    monkeypatch.setenv("FIREWORKS_API_KEY", "platform-key")
    monkeypatch.setattr("src.server.database.api_keys.get_byok_configs_for_providers", _keys)
    monkeypatch.setattr(clients, "_egress_kwargs", AsyncMock(return_value={}))
    monkeypatch.setattr("src.server.services.membership.access_tier", _tier)
    monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: True)
    return state


async def _client(ladder, model=MODEL, *, fast=True):
    resolved = await clients.resolve_model_client(
        "u", model, is_byok=ladder.key is not None, fast=fast,
        allow_platform_fallback=True, policy=ALLOW_ALL, _pref_cache={},
    )
    return resolved.client


def _gated(monkeypatch, tier):
    entry = LLM.get_model_config().llm_config[MODEL]
    monkeypatch.setitem(entry, "fast", {**entry["fast"], "tier": tier})


@pytest.mark.asyncio
async def test_a_fast_turn_calls_the_fast_id_and_is_priced_as_it(ladder):
    client = await _client(ladder)
    assert client.model == FAST
    assert client.metadata["pricing_model_id"] == FAST
    assert client.metadata["manifest_model"] == MODEL
    assert client.metadata["billing_type"] == "platform"
    # The id is the whole of it: no service tier goes out beside it.
    assert "service_tier" not in client.metadata

    assert (await _client(ladder, fast=False)).model == STANDARD


@pytest.mark.asyncio
async def test_a_model_with_one_speed_ignores_fast(ladder):
    client = await _client(ladder, ONE_SPEED)
    assert client.model == "accounts/fireworks/models/glm-5p4"
    assert at_standard_speed(client) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("tier", "called"), [(0, STANDARD), (1, FAST)])
async def test_a_plan_without_the_fast_id_runs_the_standard_one(ladder, monkeypatch, tier, called):
    _gated(monkeypatch, 1)
    ladder.tier = tier
    assert (await _client(ladder)).model == called


@pytest.mark.asyncio
async def test_the_users_own_key_asks_no_plan(ladder, monkeypatch):
    _gated(monkeypatch, 3)
    ladder.key = {"api_key": "mine"}
    client = await _client(ladder)
    assert (client.model, client.metadata["billing_type"]) == (FAST, "byok")
    assert ladder.asked == []


@pytest.mark.asyncio
async def test_a_coding_plans_model_runs_fast_on_the_plans_key(ladder):
    ladder.holder, ladder.key = "fireworks-nexus", {"api_key": "plan"}
    client = await _client(ladder, PLAN_MODEL)
    assert (client.model, client.metadata["billing_type"]) == (FAST, "byok")
    assert client.anthropic_api_key.get_secret_value() == "plan"


@pytest.mark.asyncio
async def test_a_coding_plans_model_never_runs_on_the_platforms_key(ladder, monkeypatch):
    """The API key the server holds for the same models is not the plan's."""
    monkeypatch.delenv("FIREWORKS_NEXUS_API_KEY", raising=False)
    assert await _client(ladder, PLAN_MODEL) is None


@pytest.mark.asyncio
async def test_a_key_with_its_own_address_is_sent_the_fast_id_too(ladder):
    """As it is sent the standard one: what the composer offers is what runs."""
    ladder.key = {"api_key": "mine", "base_url": "https://proxy.example.com/v1"}
    client = await _client(ladder)
    assert client.model == FAST
    assert "proxy.example.com" in client.anthropic_api_url


def test_the_standard_twin_changes_only_the_id():
    fast = create_llm(MODEL, api_key="k", fast=True, reasoning_effort="max", cache_key="t-1")
    twin, standard = at_standard_speed(fast), create_llm(
        MODEL, api_key="k", reasoning_effort="max", cache_key="t-1",
    )
    assert twin.model == STANDARD and fast.model == FAST
    assert twin.metadata == standard.metadata
    ask = [("user", "hi")]
    assert twin._get_request_payload(ask) == standard._get_request_payload(ask)
    assert twin.default_headers == standard.default_headers
    # Only the fast one leaves its retries to the turn, on a connection of its own.
    assert (fast.max_retries, twin.max_retries) == (0, standard.max_retries)
    assert fast._async_client.max_retries == 0
    assert at_standard_speed(fast)._async_client.max_retries == standard.max_retries
    assert standard_model_id(fast) == standard_model_id(twin) == STANDARD


def test_a_priority_tiers_standard_twin_asks_for_none():
    """ChatGPT's fast speed is a tier on the one id, not a second id."""
    fast = create_llm(TIER_MODEL, api_key="k", service_tier="priority", cache_key="t-1")
    twin, standard = at_standard_speed(fast), create_llm(TIER_MODEL, api_key="k", cache_key="t-1")
    ask = [("user", "hi")]
    assert fast._get_request_payload(ask)["service_tier"] == "priority"
    assert twin._get_request_payload(ask) == standard._get_request_payload(ask)
    assert twin.metadata == standard.metadata
    assert fast.max_retries == standard.max_retries
    assert at_standard_speed(standard) is None
    assert not runs_fast_id(fast)


def test_a_tier_the_model_declares_is_kept_at_standard_speed():
    config = {"name": "mine", "model_id": "gpt-6.1-terra", "provider": "codex-oauth"}
    own = {**config, "parameters": {"service_tier": "flex"}}
    twin = at_standard_speed(create_llm_from_custom(own, api_key="k", service_tier="priority"))
    assert (twin.service_tier, twin.metadata["service_tier"]) == ("flex", "flex")
    own["parameters"] = {"service_tier": "priority"}
    assert at_standard_speed(create_llm_from_custom(own, api_key="k")) is None
    assert at_standard_speed(create_llm_from_custom(own, api_key="k", service_tier="priority")) is None


def test_a_chatgpt_turns_helpers_run_at_standard_speed():
    from harness.agent.turn import turn_model
    from harness.config import AgentConfig

    config = AgentConfig.create(llm=create_llm(TIER_MODEL, api_key="k", service_tier="priority"))
    turn = turn_model(config, None, config.llm_client, background=False)
    assert turn.client.service_tier == "priority"
    assert turn.role_client.service_tier is None
    assert config.role_base_client().service_tier is None


def test_the_catalog_says_what_fast_costs():
    fast = LLM.get_model_config().get_model_metadata()[MODEL]["fast"]
    assert fast == {"pricing": {"input": 0.375, "output": 1.5}, "cost": 2.5}
    assert "fast" not in LLM.get_model_config().get_model_metadata()[ONE_SPEED]


@pytest.mark.parametrize("override", [True, False])
def test_a_fast_client_handed_in_runs_only_the_main_agent(override):
    from harness.agent.turn import turn_model
    from harness.config import AgentConfig

    fast = create_llm(MODEL, api_key="k", fast=True)
    config = AgentConfig.create(llm=create_llm(MODEL, api_key="k") if override else fast)
    turn = turn_model(config, fast if override else None, config.llm_client, background=False)

    assert (turn.client.model, turn.role_client.model) == (FAST, STANDARD)
    if not override:
        assert config.role_base_client().model == STANDARD
