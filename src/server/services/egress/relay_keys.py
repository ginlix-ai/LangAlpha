"""The keys the egress relay secret is turned into, one per use.

``EGRESS_RELAY_SECRET`` is one setting that keys two credentials: the relay
JWT every sandbox holds, and the execution token an approved order carries to
the relay. Each has a key of its own, derived with HKDF-SHA256 under a label
naming its use, so a MAC made for one can never be presented as the other.
Relay JWTs are verified under theirs and under the setting itself, and are
signed with the setting itself unless ``EGRESS_RELAY_JWT_SIGNING`` is
"derived" (``relay_jwt_signing_key``): builds before the derived key sign and
verify with the setting, and a sandbox calls whichever replica answers, so the
derived key can sign only once no such build serves the relay. The setting
itself signs nothing else, so the two uses stay apart either way.

A secret shorter than ``MIN_SECRET_BYTES`` is refused, at boot and again
wherever a key is derived, so no path signs or verifies with one. An empty
secret means the relay is off: the boot check passes it. Since the server
cannot start with a short one, every place that asks whether the relay is on
reads the setting's truthiness.
"""

from __future__ import annotations

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

__all__ = [
    "MIN_SECRET_BYTES",
    "RelaySecretError",
    "check_relay_secret",
    "check_relay_secret_at_boot",
    "execution_token_key",
    "relay_jwt_key",
    "relay_jwt_signing_key",
]

#: The values ``EGRESS_RELAY_JWT_SIGNING`` takes.
RELAY_JWT_SIGNING_MODES = frozenset({"secret", "derived"})

# HS256 and HMAC-SHA256 both want a key at least as long as the digest.
MIN_SECRET_BYTES = 32
_KEY_BYTES = 32

# One label per use. Changing a label rotates that key: every token signed
# under the old one stops verifying.
_RELAY_JWT_INFO = b"langalpha egress relay jwt v1"
_EXECUTION_TOKEN_INFO = b"langalpha egress execution token v1"


class RelaySecretError(ValueError):
    """The configured relay secret is too short to key the relay."""


def check_relay_secret(secret: str) -> None:
    """Raise unless ``secret`` is long enough to derive the relay's keys."""
    length = len((secret or "").encode("utf-8"))
    if length < MIN_SECRET_BYTES:
        raise RelaySecretError(
            f"EGRESS_RELAY_SECRET is {length} bytes; the egress relay needs at "
            f"least {MIN_SECRET_BYTES}. Generate one with `openssl rand -hex 32`, "
            "or leave it unset to turn the egress relay off."
        )


def check_relay_secret_at_boot() -> None:
    """Refuse to start with a relay secret too short to use. Unset passes:
    the relay is off and nothing derives a key from it."""
    from src.config import env

    if env.EGRESS_RELAY_SECRET:
        check_relay_secret(env.EGRESS_RELAY_SECRET)
    if env.EGRESS_RELAY_JWT_SIGNING not in RELAY_JWT_SIGNING_MODES:
        raise ValueError(
            f"EGRESS_RELAY_JWT_SIGNING={env.EGRESS_RELAY_JWT_SIGNING!r} is not one of "
            "secret or derived."
        )


def _derive(secret: str, info: bytes) -> bytes:
    check_relay_secret(secret)
    return HKDF(
        algorithm=hashes.SHA256(), length=_KEY_BYTES, salt=None, info=info
    ).derive(secret.encode("utf-8"))


def relay_jwt_key(secret: str) -> bytes:
    """The HS256 key derived for relay JWTs, which they are verified with."""
    return _derive(secret, _RELAY_JWT_INFO)


def relay_jwt_signing_key(secret: str) -> str | bytes:
    """The key a relay JWT is signed with: ``secret`` itself, which every
    build verifies, unless ``EGRESS_RELAY_JWT_SIGNING`` is "derived"."""
    from src.config import env

    check_relay_secret(secret)
    if env.EGRESS_RELAY_JWT_SIGNING == "derived":
        return relay_jwt_key(secret)
    return secret


def execution_token_key(secret: str) -> bytes:
    """The HMAC-SHA256 key execution tokens are signed and verified with."""
    return _derive(secret, _EXECUTION_TOKEN_INFO)
