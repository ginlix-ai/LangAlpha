"""The public fallback encryption key is refused on a multi-user server, and
only warned about on a single-user one."""

import pytest

from src.config import settings
from src.config.encryption import KNOWN_FALLBACK_KEY, check_key_at_boot


def test_another_key_passes_anywhere(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "a-unique-key")
    monkeypatch.setattr(settings, "HOST_MODE", "platform")
    assert check_key_at_boot() is None


def test_the_fallback_key_on_a_single_user_server_is_only_warned_about(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", KNOWN_FALLBACK_KEY)
    monkeypatch.setattr(settings, "HOST_MODE", "oss")
    warning = check_key_at_boot()
    assert "publicly known" in warning
    # A new key alone would leave what was saved unreadable: rotate first.
    assert "reencrypt_secrets.py" in warning and "--rotate-from-env" in warning
    assert warning.index("reencrypt_secrets.py") < warning.index("Second, set BYOK_ENCRYPTION_KEY")


def test_the_fallback_key_on_a_multi_user_server_fails_the_boot(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", KNOWN_FALLBACK_KEY)
    monkeypatch.setattr(settings, "HOST_MODE", "platform")
    with pytest.raises(RuntimeError, match="public default") as refused:
        check_key_at_boot()
    # The refusal names the rotation that keeps what was saved.
    message = str(refused.value)
    assert "reencrypt_secrets.py" in message and "--rotate-from-env" in message
    # Read top to bottom: rotate first, then set the new key.
    assert message.index("reencrypt_secrets.py") < message.index("Second, set BYOK_ENCRYPTION_KEY")
