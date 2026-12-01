"""Registry wiring for the market-watch skill (tool-less), and the feature
gate it rides on, shown on a base skill so it holds in every deployment."""

import pytest

import ptc_agent.agent.middleware.skills.registry as registry
from ptc_agent.agent.middleware.skills.registry import (
    builtin_skills,
    get_command_to_skill_map,
    get_skill,
    get_skill_registry,
    list_skills,
    skills_outside_sandbox,
)

#: The market-watch skill is finance's.
finance = pytest.mark.pack("finance")
#: A base skill behind a feature flag, and one behind none.
FLAGGED, UNFLAGGED = "browser", "pdf"


@finance
def test_registered_as_a_tool_less_skill():
    assert "market-watch" in builtin_skills()
    skill = builtin_skills()["market-watch"]
    assert skill.name == "market-watch"
    assert skill.tool_names == ()
    assert skill.skill_md_path == "skills/market-watch/SKILL.md"
    assert not skill.hidden
    assert skill.command == "market-watch"
    assert skill.feature == "market_watch"


@finance
def test_resolves_when_enabled():
    skill = get_skill("market-watch")
    assert skill is not None
    assert skill.tool_names == ()
    assert skill.command == "market-watch"
    assert "market-watch" in get_skill_registry()


@finance
def test_synced_to_sandbox_and_command_mapped():
    assert "market-watch" not in skills_outside_sandbox()
    assert get_command_to_skill_map().get("market-watch") == "market-watch"


@finance
def test_feature_off_hides_the_skill_everywhere(monkeypatch):
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: False)

    assert get_skill("market-watch") is None
    assert "market-watch" not in get_skill_registry()
    assert "market-watch" in skills_outside_sandbox()
    assert "market-watch" not in get_command_to_skill_map()
    assert "market-watch" not in {s["name"] for s in list_skills()}


def test_feature_off_leaves_unflagged_skills_untouched(monkeypatch):
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: False)

    assert get_skill(FLAGGED) is None
    assert get_skill(UNFLAGGED) is not None
    assert UNFLAGGED in builtin_skills()
    assert UNFLAGGED not in skills_outside_sandbox()
    assert UNFLAGGED in {s["name"] for s in list_skills()}


@finance
def test_feature_off_leaves_finance_unflagged_skills_untouched(monkeypatch):
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: False)

    assert get_skill("chart-annotation") is not None
    assert "chart-annotation" in {s["name"] for s in list_skills()}


@pytest.mark.parametrize(
    "flagged,unflagged",
    [
        (FLAGGED, UNFLAGGED),
        pytest.param("market-watch", "chart-annotation", marks=finance),
    ],
)
def test_injected_resolver_overrides_system_gate(monkeypatch, flagged, unflagged):
    # The agent-build path: an injected per-user resolver decides the flagged
    # skill regardless of the system gate. Unflagged skills stay untouched.
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: True)
    off = get_skill_registry(feature_resolver=lambda key: False)
    assert flagged not in off
    assert unflagged in off  # feature is None → resolver never consulted

    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: False)
    on = get_skill_registry(feature_resolver=lambda key: True)
    assert flagged in on
