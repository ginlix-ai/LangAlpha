"""Exness Trader API request signing (``EXN-SIGN-VERSION: 1``).

The payload is a compact JSON object in a fixed key order, serialized once:
the same UTF-8 bytes go out base64url-encoded as ``EXN-DATA`` and are what the
Ed25519 key signs into ``EXN-SIGN``. Exness's published test vector (the RFC
8032 test key) is pinned in the tests, so a change here that breaks the bytes
fails before it reaches the vendor.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import time

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

SIGN_VERSION = 1
_HEX_KEY = re.compile(r"[0-9a-fA-F]{128}")
_IDEMPOTENCY_KEY = re.compile(r"[A-Za-z0-9._~-]{5,128}")


def b64url(raw: bytes) -> str:
    """Base64url without padding, the encoding every signed header uses."""
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def body_hash(body: bytes) -> str:
    """SHA-256 of the exact transmitted body bytes; empty for a request with none."""
    return b64url(hashlib.sha256(body).digest())


def load_signing_key(text: str) -> Ed25519PrivateKey:
    """The key from either form Key Management gives out.

    Exness-generated keys are 128 hex characters: the 32-byte seed, then the
    32-byte public key, which is checked against the seed so a pasted key with
    a typo fails here rather than as a signature error at the vendor. A key the
    user generated is unencrypted PKCS#8 PEM.
    """
    text = (text or "").strip()
    if text.startswith("-----BEGIN"):
        key = serialization.load_pem_private_key(text.encode(), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError("the PEM key is not an Ed25519 key")
        return key
    if not _HEX_KEY.fullmatch(text):
        raise ValueError("expected 128 hex characters or an unencrypted PKCS#8 PEM key")
    raw = bytes.fromhex(text)
    key = Ed25519PrivateKey.from_private_bytes(raw[:32])
    public = key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    if public != raw[32:]:
        raise ValueError("the key's public half does not match its seed")
    return key


def valid_idempotency_key(value: str) -> bool:
    return bool(_IDEMPOTENCY_KEY.fullmatch(value))


def signed_headers(
    *,
    api_key: str,
    key: Ed25519PrivateKey,
    method: str,
    path_with_query: str,
    body: bytes = b"",
    idempotency_key: str = "",
    timestamp_ms: int | None = None,
) -> dict[str, str]:
    """The six signing headers for one request.

    ``path_with_query`` is the path and query exactly as they go on the wire:
    the vendor compares the signed path with the one it received, without
    reordering or re-encoding either. A GET signs an empty idempotency key; a
    mutating request needs a non-empty one, which is also how a retry is
    recognized as the same request.
    """
    timestamp = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
    payload = json.dumps(
        {
            "api_key": api_key,
            "idempotency_key": idempotency_key,
            "timestamp": timestamp,
            "sign_version": SIGN_VERSION,
            "method": method.upper(),
            "path": path_with_query,
            "body_hash": body_hash(body),
        },
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return {
        "EXN-API-KEY": api_key,
        "EXN-IDEMPOTENCY-KEY": idempotency_key,
        "EXN-TIMESTAMP": str(timestamp),
        "EXN-SIGN-VERSION": str(SIGN_VERSION),
        "EXN-DATA": b64url(payload),
        "EXN-SIGN": b64url(key.sign(payload)),
    }
