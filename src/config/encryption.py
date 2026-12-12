"""
Shared encryption key helper for pgcrypto-based encryption at rest.

Used by api_keys.py and oauth_tokens.py for pgp_sym_encrypt/decrypt. The
cipher options every encrypt passes, and the columns that hold the output, are
in src/server/database/encrypted_columns.py.
"""

import os


def get_encryption_key() -> str:
    """Return the symmetric encryption key for data stored at rest."""
    key = os.getenv("BYOK_ENCRYPTION_KEY")
    if not key:
        raise RuntimeError(
            "BYOK_ENCRYPTION_KEY environment variable is not set. "
            "Required for encrypting sensitive data at rest."
        )
    return key


def encryption_configured() -> bool:
    """True when the at-rest encryption key is set — i.e. encrypted stores
    (vault secrets, BYOK keys, OAuth tokens) can hold data at all."""
    return bool(os.getenv("BYOK_ENCRYPTION_KEY"))


#: The key docker-compose.yml falls back to when none is set: public, so data
#: encrypted with it is not confidential.
KNOWN_FALLBACK_KEY = "langalpha-local-dev-encryption-key"

#: How to leave the fallback key without losing what was saved under it.
_ROTATE_OFF_FALLBACK = (
    "First, if anything was saved under the default, stop the application and move it "
    "to a new key without losing it: run OLD_BYOK_ENCRYPTION_KEY=<the public default> "
    "BYOK_ENCRYPTION_KEY=<new key> uv run python scripts/ops/reencrypt_secrets.py "
    "--rotate-from-env OLD_BYOK_ENCRYPTION_KEY --application-stopped --apply. "
    "Second, set BYOK_ENCRYPTION_KEY to that new, unique key "
    "(openssl rand -hex 32) and start the application."
)


def check_key_at_boot() -> str | None:
    """Refuse to start a multi-user server on the public fallback key: what it
    encrypts there is other people's credentials. A single-user server starts
    wherever it is reached from; return the warning to log, or None for any
    other key."""
    if os.getenv("BYOK_ENCRYPTION_KEY") != KNOWN_FALLBACK_KEY:
        return None
    from src.config import settings

    if settings.multi_user():
        raise RuntimeError(
            "BYOK_ENCRYPTION_KEY is the public default from the repository, and this "
            "server is multi-user. " + _ROTATE_OFF_FALLBACK
        )
    return (
        "BYOK_ENCRYPTION_KEY is set to the default value from the repository. "
        "User API keys are encrypted with a publicly known key. " + _ROTATE_OFF_FALLBACK
    )
