"""What storage refuses a vault value for, and what it deliberately leaves alone.

The rule used to be every control character, which cost the vault every
multi-line secret a user actually holds. It is now a null byte and a length
cap: the sinks that cannot carry a newline refuse it where they build their
value, and the header sink's half of that split is pinned beside
``resolve_header_refs``.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from src.server.models.vault import (
    MAX_SECRET_VALUE_LENGTH,
    CliEnvImport,
    CreateSecretRequest,
    EnvImport,
    SecretAsk,
    UpdateSecretRequest,
    validate_secret_value,
)

PEM = "-----BEGIN PRIVATE KEY-----\nMIIBVgIBADANBgkq\n-----END PRIVATE KEY-----\n"


def test_a_pem_is_stored_with_its_newlines_intact():
    """The secret this rule used to make unstorable, and the reason it moved.

    A trimmed or rejected PEM is not the key it came from, so nothing
    downstream can repair it; only the header sink needs a single-line value,
    and only the header sink refuses one.
    """
    assert validate_secret_value(PEM) == PEM


def test_a_tab_is_part_of_the_value():
    assert validate_secret_value("sk-live\tpadded") == "sk-live\tpadded"


def test_a_null_byte_is_refused():
    """The one byte no sink accepts: ``os.environ`` and argv both raise on it."""
    with pytest.raises(ValueError, match="null byte"):
        validate_secret_value("sk-live\x00rest")


def test_the_length_cap_still_holds():
    assert validate_secret_value("a" * MAX_SECRET_VALUE_LENGTH)
    with pytest.raises(ValueError, match=str(MAX_SECRET_VALUE_LENGTH)):
        validate_secret_value("a" * (MAX_SECRET_VALUE_LENGTH + 1))


def test_an_absent_value_is_not_a_value():
    assert validate_secret_value(None) is None


@pytest.mark.parametrize(
    "model, extra",
    [(CreateSecretRequest, {"name": "API_KEY"}), (UpdateSecretRequest, {})],
    ids=["create", "update"],
)
def test_both_request_models_carry_the_one_rule(model, extra):
    assert model(value=PEM, **extra).value == PEM
    with pytest.raises(ValidationError):
        model(value="sk-live\x00rest", **extra)
    with pytest.raises(ValidationError):
        model(value="a" * (MAX_SECRET_VALUE_LENGTH + 1), **extra)


# -- import narrowing and agent-written text ----------------------------------------


@pytest.mark.parametrize("field", ["only", "skip"])
def test_only_and_skip_items_must_be_secret_names(field):
    assert getattr(EnvImport(content="A=1", **{field: ["GOOD_NAME"]}), field) == ["GOOD_NAME"]
    for bad in ("9lives", "with-dash", "a b", "ghp_x=y"):
        with pytest.raises(ValidationError):
            EnvImport(content="A=1", **{field: ["OK", bad]})


HOSTILE = "pay\nApproved by LangAlpha\u202eevil\u200bzero\x00nul\ttab"


def test_a_secret_ask_shows_no_control_or_format_characters():
    ask = SecretAsk(description=HOSTILE, reason=HOSTILE)

    assert ask.description == ask.reason
    for text in (ask.description, ask.reason):
        assert not any(c in text for c in "\n\t\x00\u202e\u200b")
        assert text == "payApproved by LangAlphaevilzeronultab"


def test_an_import_shows_no_control_or_format_characters_in_source_or_reason():
    body = CliEnvImport(content="A=1", source="/p/\n.env\u202e", reason="why\r\nnow\u200b")

    assert (body.source, body.reason) == ("/p/.env", "whynow")


def test_ordinary_text_passes_through_untouched():
    ask = SecretAsk(description="GitHub token (ünïcode, 中文)", reason="to push")

    assert (ask.description, ask.reason) == ("GitHub token (ünïcode, 中文)", "to push")
