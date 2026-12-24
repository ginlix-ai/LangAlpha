"""The browser skill follows the user's Browser setting."""

import harness.agent.middleware.skills.registry as registry
from harness.agent.middleware.skills.registry import get_skill_registry
from src.config.features import FeatureGate, feature_catalog


def test_the_browser_is_opt_out_and_owns_its_skill():
    assert feature_catalog()["browser"].gate is FeatureGate.OPT_OUT
    assert registry.builtin_skills()["browser"].feature == "browser"


def test_the_skill_follows_each_person_s_switch(monkeypatch):
    # The agent's build passes the turn's user's resolver, which wins over the
    # deployment's default either way.
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: True)
    assert "browser" not in get_skill_registry(feature_resolver=lambda key: key != "browser")
    monkeypatch.setattr(registry, "is_feature_enabled_system", lambda key: False)
    assert "browser" in get_skill_registry(feature_resolver=lambda key: True)
