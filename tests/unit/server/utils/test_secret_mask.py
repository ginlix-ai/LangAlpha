"""Masks show a secret's ends only when they are a small part of it."""

import pytest

from src.server.app.api_keys import _mask_key
from src.server.database.user_vault_secrets import _mask
from src.server.utils.secret_mask import MIN_MASKABLE_LENGTH, visible_ends


@pytest.mark.parametrize("n", range(0, MIN_MASKABLE_LENGTH))
def test_a_short_secret_shows_nothing(n):
    assert visible_ends("x" * n) is None
    assert _mask_key("x" * n) == "****"
    assert _mask("x" * n) == "••••••••"


@pytest.mark.parametrize("n", range(MIN_MASKABLE_LENGTH, 80))
def test_what_is_shown_is_at_most_a_quarter(n):
    secret = "".join(chr(33 + i % 90) for i in range(n))
    prefix, suffix = visible_ends(secret)
    assert len(prefix) + len(suffix) <= n / 4
    assert len(prefix) <= 3 and len(suffix) <= 4
    assert secret.startswith(prefix) and secret.endswith(suffix)


def test_a_provider_prefix_survives_in_a_realistic_key():
    key = "sk-proj-" + "a" * 40 + "WXYZ"
    assert _mask_key(key) == "sk-...WXYZ"
    assert _mask(key) == "sk-••••WXYZ"


def test_a_nine_character_secret_is_no_longer_mostly_shown():
    assert _mask_key("abcdefghi") == "****"
    assert _mask("abcdefghi") == "••••••••"
