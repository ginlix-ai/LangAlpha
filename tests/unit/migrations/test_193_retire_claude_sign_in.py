"""What 193 takes out of a user's saved choices with the Claude sign-in, and
what it leaves. Run against a database in
``tests/integration/test_193_retire_claude_sign_in_migration.py``."""

import importlib.util
from pathlib import Path

import pytest

_FILE = Path(__file__).resolve().parents[3] / "migrations/versions/193_retire_claude_sign_in.py"


@pytest.fixture(scope="module")
def rewrite():
    spec = importlib.util.spec_from_file_location("migration_193", _FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.without_sign_in


SIGNED = "claude-opus-5-6-oauth"
#: Retired before the sign-in was, one of those with the 1M context window.
RETIRED = "claude-opus-4-6-oauth-1m"


def test_every_slot_holding_one_is_cleared_and_the_rest_kept(rewrite):
    model, other, gone = rewrite(
        {
            "preferred_model": SIGNED,
            "preferred_background_model": RETIRED,
            "fetch_model": "gpt-6.3",
            "compaction_model": SIGNED,
            "summarization_model": "claude-opus-5-6-code",
            "reasoning_effort": "high",
            "profiles": {SIGNED: {"reasoning_effort": "max"}, "gpt-6.3": {"fast_mode": True}},
        },
        {
            "starred_models": [SIGNED, "claude-opus-5-6", RETIRED],
            "hidden_quick_access_models": [RETIRED],
            "feature_overrides": {"claude_oauth": True, "browser": True},
            "claude_sign_in_notice_dismissed": "2026-01-01",
            "theme": "dark",
        },
    )
    assert model == {
        "fetch_model": "gpt-6.3",
        "summarization_model": "claude-opus-5-6-code",
        "reasoning_effort": "high",
        "profiles": {"gpt-6.3": {"fast_mode": True}},
    }
    assert other == {
        "starred_models": ["claude-opus-5-6"],
        "hidden_quick_access_models": [],
        "feature_overrides": {"browser": True},
        "theme": "dark",
    }
    assert gone == set()


def test_an_emptied_fallback_list_stays_empty(rewrite):
    """Deleted, the user would get the deployment's list, which they never picked."""
    model, _, _ = rewrite({"fallback_models": [SIGNED, RETIRED]}, {})
    assert model == {"fallback_models": []}


def test_a_cleared_slot_does_not_bring_back_its_older_copy(rewrite):
    model, other, _ = rewrite({"preferred_model": SIGNED}, {"preferred_model": "gpt-5", "fetch_model": SIGNED})
    assert (model, other) == ({}, {})


def test_a_custom_model_on_the_sign_in_goes_with_the_slots_naming_it(rewrite):
    model, _, gone = rewrite(
        {
            "preferred_model": "my-opus",
            "fallback_models": ["my-opus", "glm-5"],
            "custom_models": [
                {"name": "my-opus", "provider": "claude-oauth"},
                {"name": "glm-5", "provider": "z-ai"},
            ],
        },
        {},
    )
    assert model == {"fallback_models": ["glm-5"], "custom_models": [{"name": "glm-5", "provider": "z-ai"}]}
    assert gone == {"my-opus"}


def test_a_custom_provider_built_on_the_sign_in_goes_with_its_models(rewrite):
    other_provider = {"name": "my-gateway", "parent_provider": "anthropic"}
    other_model = {"name": "gw-opus", "provider": "my-gateway"}
    model, _, gone = rewrite(
        {
            "preferred_model": "my-opus",
            "fallback_models": ["my-opus", "gw-opus"],
            "custom_providers": [{"name": "my-claude", "parent_provider": "claude-oauth"}, other_provider],
            "custom_models": [{"name": "my-opus", "provider": "my-claude"}, other_model],
        },
        {},
    )
    assert model == {
        "fallback_models": ["gw-opus"], "custom_providers": [other_provider], "custom_models": [other_model],
    }
    assert gone == {"my-opus", "my-claude"}


def test_a_choice_of_the_providers_own_name_goes_with_it(rewrite):
    """A custom provider's name can be picked as a model with no entry of its own."""
    providers = [{"name": "my-claude", "parent_provider": "claude-oauth"}]
    picked = {"preferred_model": "my-claude", "fallback_models": ["my-claude", "glm-5"], "custom_providers": providers}
    assert rewrite(picked, {"starred_models": ["my-claude"]}) == (
        {"fallback_models": ["glm-5"], "custom_providers": []}, {"starred_models": []}, {"my-claude"},
    )

    own = [{"name": "my-claude", "provider": "z-ai"}]
    model, _, gone = rewrite({**picked, "custom_models": own}, {})
    assert (model["preferred_model"], gone) == ("my-claude", set())


def test_an_older_copy_the_app_no_longer_reads_decides_nothing(rewrite):
    """``other_preference`` is read only for a key ``model_preference`` lacks."""
    live = {
        "preferred_model": "my-model",
        "custom_providers": [{"name": "foo", "parent_provider": "anthropic"}],
        "custom_models": [{"name": "my-model", "provider": "foo"}],
    }
    stale = {"custom_providers": [{"name": "foo", "parent_provider": "claude-oauth"}]}
    assert rewrite(live, stale)[0] == live

    model, _, gone = rewrite(
        {"preferred_model": "my-model", "custom_models": [{"name": "my-model", "provider": "claude-oauth"}]},
        {"custom_models": [{"name": "my-model", "provider": "anthropic"}]},
    )
    assert (model, gone) == ({"custom_models": []}, {"my-model"})


def test_entries_of_the_wrong_shape_do_not_stop_the_rest(rewrite):
    odd = [{"name": ["x"], "provider": []}, {"name": "y", "provider": {"a": 1}}, "text", None]
    model, _, gone = rewrite({"preferred_model": SIGNED, "custom_models": odd, "custom_providers": odd}, {})
    assert (model, gone) == ({"custom_models": odd, "custom_providers": odd}, set())


def test_a_custom_model_of_the_users_own_under_such_a_name_stays(rewrite):
    saved = {
        "preferred_model": SIGNED,
        "fallback_models": [SIGNED],
        "custom_models": [{"name": SIGNED, "provider": "anthropic"}],
    }
    assert rewrite(saved, {"starred_models": [SIGNED]}) == (saved, {"starred_models": [SIGNED]}, set())


def test_a_custom_provider_of_the_users_own_under_such_a_name_stays(rewrite):
    providers = [{"name": SIGNED, "parent_provider": "anthropic"}]
    saved = {"preferred_model": SIGNED, "custom_providers": providers}
    assert rewrite(saved, {}) == (saved, {}, set())

    # The slot named the model on the sign-in, which came before the provider.
    models = [{"name": SIGNED, "provider": "claude-oauth"}]
    assert rewrite({**saved, "custom_models": models}, {}) == (
        {"custom_providers": providers, "custom_models": []}, {}, {SIGNED},
    )


@pytest.mark.parametrize("value", [None, [], "claude-opus-5-6-oauth", 3])
def test_a_column_that_is_no_object_reads_as_empty(rewrite, value):
    assert rewrite(value, value) == ({}, {}, set())


def test_values_of_the_wrong_shape_are_left_alone(rewrite):
    model = {"preferred_model": 3, "fallback_models": SIGNED, "custom_models": "none", "profiles": [SIGNED]}
    other = {"starred_models": None, "feature_overrides": "x"}
    assert rewrite(model, other) == (model, other, set())
