"""Whether a helper's failure report was signed by its tunnel's key.

A helper whose tunnel cannot come up reports over HTTPS instead of its
control channel (``helper/contract/report``), and the signature, by the key
its tunnel logs in with, is the report's only credential. That key is the one
the gateway checks the tunnel's logins against, so the signature is checked
by the same library, as SSH encodes it for the key's type.
"""

from __future__ import annotations

import hashlib

import asyncssh
from asyncssh.packet import String

# The tunnel key types a helper makes: Ed25519, and ECDSA, a helper paired now
# making P-384 ones. Any other a tunnel holds signs no report.
_REPORT_KEY_TYPES = frozenset(
    {
        b"ssh-ed25519",
        b"ecdsa-sha2-nistp256",
        b"ecdsa-sha2-nistp384",
        b"ecdsa-sha2-nistp521",
    }
)


def signed_text(tunnel_id: str, timestamp: str, body: bytes) -> bytes:
    """The text a report's signature covers: the tunnel id, the timestamp
    and the body's SHA-256 in lowercase hex, joined by newlines with none
    after the last."""
    return f"{tunnel_id}\n{timestamp}\n{hashlib.sha256(body).hexdigest()}".encode()


def verifies(public_key: str, signature: bytes, signed: bytes) -> bool:
    """Whether *signature*, the blob SSH signs with for the key's type (an
    Ed25519 key's raw 64 bytes, an ECDSA key's ``r`` and ``s``), is the
    tunnel key *public_key*'s over *signed*."""
    try:
        key = asyncssh.import_public_key(public_key)
    except (asyncssh.KeyImportError, ValueError):
        return False
    if key.algorithm not in _REPORT_KEY_TYPES:
        return False
    return key.verify(signed, String(key.algorithm) + String(signature))
