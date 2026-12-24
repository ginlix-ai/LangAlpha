"""Shared SSH signature format for helper reports.

A failure report uses the tunnel key, its tunnel ID and a Unix timestamp.
An inventory reply uses the SSH host key, a protocol label and a fresh
gateway challenge. See helper/contract/README.md.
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


def signed_text(subject: str, challenge: str, body: bytes) -> bytes:
    return f"{subject}\n{challenge}\n{hashlib.sha256(body).hexdigest()}".encode()


def verifies(public_key: str, signature: bytes, signed: bytes) -> bool:
    """Whether *signature*, the blob SSH signs with for the key's type (an
    Ed25519 key's raw 64 bytes, an ECDSA key's ``r`` and ``s``), is the
    supplied key's over *signed*."""
    try:
        key = asyncssh.import_public_key(public_key)
    except (asyncssh.KeyImportError, ValueError):
        return False
    if key.algorithm not in _REPORT_KEY_TYPES:
        return False
    return key.verify(signed, String(key.algorithm) + String(signature))
