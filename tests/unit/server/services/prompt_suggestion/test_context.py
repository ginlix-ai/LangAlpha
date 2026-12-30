from types import SimpleNamespace

import pytest

from harness.config.agent import PromptSuggestionConfig
from src.server.services.prompt_suggestion.context import context_for


def _config(payer=None, *, chosen=None, on=True):
    settings = PromptSuggestionConfig()
    settings.context = chosen
    return SimpleNamespace(
        feature_enabled=lambda key: on and key == "prompt_suggestions",
        prompt_suggestions=settings,
        credential_payer=payer and SimpleNamespace(payer=payer),
    )


@pytest.mark.parametrize(
    ("payer", "context"),
    [
        ("own_key", "auto_thread"),
        ("subscription", "auto_thread"),
        ("credits", "digest"),
        ("server_key", "digest"),
        ("local", "digest"),
        (None, "digest"),
    ],
)
def test_automatic_goes_by_who_pays(payer, context):
    assert context_for(_config(payer)) == context


def test_a_choice_wins_over_who_pays():
    assert context_for(_config("own_key", chosen="digest")) == "digest"
    assert context_for(_config("credits", chosen="thread")) == "thread"


def test_off_predicts_nothing():
    assert context_for(_config("own_key", chosen="thread", on=False)) is None
