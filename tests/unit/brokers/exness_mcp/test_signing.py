"""Exness's published signing example, byte for byte."""

import pytest

from brokers.exness_mcp.signing import load_signing_key, signed_headers

# The RFC 8032 Test 1 key Exness's code examples sign with ("public test key,
# not a credential"), and the request and outputs they publish for it.
HEX_KEY = (
    "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
    "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
)
PEM_KEY = (
    "-----BEGIN PRIVATE KEY-----\n"
    "MC4CAQAwBQYDK2VwBCIEIJ1hsZ3v/VpguoRK9JLsLMREScVpezJpGXA7rAMcrn9g\n"
    "-----END PRIVATE KEY-----\n"
)
EXN_DATA = (
    "eyJhcGlfa2V5IjoiZXhuc2stc3ludGhldGljLWV4YW1wbGUiLCJpZGVtcG90ZW5jeV9rZXkiOiIiLCJ0aW1lc3RhbXAi"
    "OjE3NzM2NTYwNzAxMjMsInNpZ25fdmVyc2lvbiI6MSwibWV0aG9kIjoiR0VUIiwicGF0aCI6Ii92MS90cmFkaW5nL2Fj"
    "Y2Vzcy1wb2ludD9hY2NvdW50X2lkPTEyMzQ1NiIsImJvZHlfaGFzaCI6IjQ3REVRcGo4SEJTYS1fVEltVy01SkNldVFl"
    "UmttNU5NcEpXWkczaFN1RlUifQ"
)
EXN_SIGN = "l-H_Acia8YoTjKFMg-3fon3NOEX8TalNVA7c01DQ9dHb7pVBJC4y06qC-DbpETzh1KToiOprqEV6uzN3t69ICQ"


@pytest.mark.parametrize("key_text", [HEX_KEY, PEM_KEY])
def test_the_published_example_signs_identically(key_text):
    headers = signed_headers(
        api_key="exnsk-synthetic-example",
        key=load_signing_key(key_text),
        method="GET",
        path_with_query="/v1/trading/access-point?account_id=123456",
        timestamp_ms=1773656070123,
    )
    assert headers == {
        "EXN-API-KEY": "exnsk-synthetic-example",
        "EXN-IDEMPOTENCY-KEY": "",
        "EXN-TIMESTAMP": "1773656070123",
        "EXN-SIGN-VERSION": "1",
        "EXN-DATA": EXN_DATA,
        "EXN-SIGN": EXN_SIGN,
    }


def test_a_hex_key_whose_halves_disagree_is_refused():
    tampered = HEX_KEY[:-2] + ("00" if HEX_KEY[-2:] != "00" else "01")
    with pytest.raises(ValueError, match="public half"):
        load_signing_key(tampered)


@pytest.mark.parametrize("text", ["", "not a key", "ab" * 32])
def test_anything_else_is_refused(text):
    with pytest.raises(ValueError):
        load_signing_key(text)
