"""The feature flags a pack's agent part declares: placed among the
catalog's own, off on a server that does not run the pack, and refused at
install when they clash."""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import src.config.features as features
from harness.agent.parts import AgentPart
from src.config.features import (
    FeatureSpec,
    PlacedFeature,
    default_feature_enabled,
    effective_flags,
    feature_catalog,
    get_feature_specs,
    has_plan_gated_features,
    is_feature_enabled_system,
    system_flag,
)
from src.config.models import FeatureFlagOverride, InfrastructureConfig
from src.packs.finance.features import features as finance_features
from tests.conftest import create_test_app

FINANCE = ("market_watch", "order_wakeups", "a_share_pack", "tradingview_chart")

# The order the settings page lists and ``requires`` is checked in, which a
# pack placing its flags must leave as it was when the catalog held them.
WITH_FINANCE = (
    "agent_plan",
    "market_watch",
    "bots",
    "thread_handles",
    "browser",
    "site_crawl",
    "finder_sync",
    "drive",
    "wakeups",
    "order_wakeups",
    "scratchpad",
    "prompt_suggestions",
    "file_mentions",
    "page_tabs",
    "provider_compaction",
    "idle_compaction",
    "a_share_pack",
    "tradingview_chart",
    "claude_code_runtime",
    "computer_sizes",
    "teams",
    "org_connectors",
    "org_library",
    "shared_workspaces",
    "shared_workspaces_member_context",
    "bots_in_shared_workspaces",
    "workspace_bots",
)


def _config(monkeypatch, **overrides) -> None:
    cfg = InfrastructureConfig(
        features={k: FeatureFlagOverride(**v) for k, v in overrides.items()}
    )
    monkeypatch.setattr(features, "get_infrastructure_config", lambda: cfg)


def test_finance_places_its_flags_where_the_catalog_listed_them(deploy):
    deploy("finance")
    catalog = feature_catalog()
    assert tuple(catalog) == WITH_FINANCE
    own = {
        key: replace(spec, description=spec.description.format(product="LangAlpha"))
        for key, spec in features._OWN.items()
    }
    by_key = {**own, **{p.spec.key: p.spec for p in finance_features()}}
    assert list(catalog.values()) == [by_key[key] for key in WITH_FINANCE]
    assert all(catalog[p.spec.key] is p.spec for p in finance_features())


@pytest.mark.usefixtures("without_finance")
def test_without_finance_its_flags_are_off_and_unlisted(monkeypatch):
    # A deployment override and a user's choice reach nothing.
    _config(monkeypatch, market_watch={"enabled": True, "gate": "none"})
    assert tuple(get_feature_specs()) == tuple(k for k in WITH_FINANCE if k not in FINANCE)
    for key in FINANCE:
        assert system_flag(key).enabled is False
        assert is_feature_enabled_system(key) is False
        assert default_feature_enabled(key) is False
    resolved = effective_flags(dict.fromkeys(FINANCE, True), platform_mode=False)
    assert not set(FINANCE) & set(resolved)
    assert has_plan_gated_features() is False


@pytest.mark.usefixtures("without_finance")
def test_a_key_nothing_declares_still_raises():
    with pytest.raises(KeyError):
        system_flag("no_such_feature")
    with pytest.raises(KeyError):
        is_feature_enabled_system("no_such_feature")


@pytest_asyncio.fixture
async def features_client():
    from src.server.app.features import router

    async with AsyncClient(
        transport=ASGITransport(app=create_test_app(router)), base_url="http://test"
    ) as client:
        yield client


@pytest.mark.asyncio
@pytest.mark.usefixtures("without_finance")
async def test_settings_neither_list_nor_take_a_flag_of_a_pack_not_run(features_client):
    prefs = dict.fromkeys(FINANCE, True)
    with patch(
        "src.server.services.features.read_feature_overrides",
        new=AsyncMock(return_value=prefs),
    ):
        listed = await features_client.get("/api/v1/features")
        put = await features_client.put("/api/v1/features/market_watch", json={"enabled": True})
    assert listed.status_code == 200
    keys = [f["key"] for f in listed.json()["features"]]
    assert keys and not set(FINANCE) & set(keys)
    assert put.status_code == 404


def _spec(key: str, **kwargs) -> FeatureSpec:
    return FeatureSpec(key=key, label=key, description="", **kwargs)


def _part(name: str, *placed: PlacedFeature) -> AgentPart:
    return AgentPart(name=name, features=lambda: placed)


def test_with_no_part_installed_the_catalog_is_its_own(installing):
    installing(())
    assert tuple(feature_catalog()) == tuple(features._OWN)
    with pytest.raises(KeyError):
        system_flag("market_watch")


def test_a_part_s_flags_stay_together_on_one_anchor(installing):
    installing((
        _part("one", PlacedFeature(_spec("a"), "drive"), PlacedFeature(_spec("b"), "a")),
        _part("two", PlacedFeature(_spec("c"), "drive"), PlacedFeature(_spec("d"), None)),
    ))
    keys = tuple(feature_catalog())
    assert keys[0] == "d"
    assert keys[keys.index("drive") :][:4] == ("drive", "a", "b", "c")


@pytest.mark.parametrize(
    ("installed", "absent", "error", "message"),
    [
        ((_part("one", PlacedFeature(_spec("drive"), None)),), (), ValueError,
         "'one' agent part gives the feature 'drive', which the catalog already has"),
        ((_part("one", PlacedFeature(_spec("x"), None)),),
         (_part("two", PlacedFeature(_spec("x"), None)),), ValueError,
         "'two' agent part gives the feature 'x', which the 'one' agent part already has"),
        ((_part("one", PlacedFeature(_spec("x"), "nowhere")),), (), ValueError,
         "places the feature 'x' after 'nowhere', which no feature has"),
        ((_part("one", PlacedFeature(_spec("x", requires=("drive",)), None)),), (),
         AssertionError, "'x' requires 'drive'"),
    ],
)
def test_a_flag_that_clashes_or_is_misplaced_is_refused_at_install(
    installing, installed, absent, error, message
):
    before = feature_catalog()
    with pytest.raises(error, match=message):
        installing(installed, absent=absent)
    assert feature_catalog() == before


def test_an_absent_parts_anchor_is_read_only_once_it_is_installed(installing):
    # Its flags are placed nowhere while absent, and its anchor may be a flag
    # of a part it is installed beside.
    away = _part("away", PlacedFeature(_spec("x"), "y"))
    installing((), absent=(away,))
    assert system_flag("x").enabled is False
    with pytest.raises(ValueError, match="after 'y', which no feature has"):
        installing((away,))
