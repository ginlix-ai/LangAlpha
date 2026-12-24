"""The backend images' TLS 1.2 cipher list keeps forward secrecy.

``deploy/openssl.cnf`` is read by the image's OpenSSL, not this test's, so the
CipherString line is applied here to a context of the test's own: what it
leaves for TLS 1.2 must all be ECDHE, with RSA certificates still usable. PSK
suites are set aside: they need a pre-shared key, which no client here sets.
"""

from __future__ import annotations

import re
import ssl
from pathlib import Path

OPENSSL_CNF = Path(__file__).resolve().parents[3] / "deploy" / "openssl.cnf"


def _tls12_ciphers() -> list[dict]:
    match = re.search(r"^CipherString\s*=\s*(\S+)\s*$", OPENSSL_CNF.read_text(), re.MULTILINE)
    assert match, f"no CipherString line in {OPENSSL_CNF}"
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.set_ciphers(match.group(1))
    return [c for c in context.get_ciphers() if c["protocol"] == "TLSv1.2"]


def test_tls12_key_exchange_is_ecdhe_only():
    kinds = {c["kea"] for c in _tls12_ciphers() if "psk" not in c["kea"]}
    assert kinds == {"kx-ecdhe"}


def test_rsa_certificates_still_authenticate_ecdhe():
    assert any(c["kea"] == "kx-ecdhe" and c["auth"] == "auth-rsa" for c in _tls12_ciphers())
