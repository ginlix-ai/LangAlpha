"""One spelling of a host name for every check that decides on it."""

from __future__ import annotations

import pytest

from src.utils.hosts import canonical_host, idna_editions_differ


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("api.ibkr.com", "api.ibkr.com"),
        ("API.IBKR.COM", "api.ibkr.com"),
        ("api.ibkr.com.", "api.ibkr.com"),
        ("api.ibkr.com..", "api.ibkr.com"),
        ("api\u3002ibkr\u3002com", "api.ibkr.com"),
        ("api\uff0eibkr\uff0ecom\uff0e", "api.ibkr.com"),
        ("api\uff61ibkr\uff61com", "api.ibkr.com"),
        ("\uff41\uff50\uff49.ibkr.com", "api.ibkr.com"),
        ("b\u00fccher.example", "xn--bcher-kva.example"),
        ("XN--BCHER-KVA.example", "xn--bcher-kva.example"),
        ("localhost\u2024", "localhost"),  # a character that folds to a dot
        ("127.0.0.1", "127.0.0.1"),
        ("\uff11\uff12\uff17.0.0.1", "127.0.0.1"),
        ("::1", "::1"),
        ("[::FFFF:A9FE:A9FE]", "[::ffff:a9fe:a9fe]"),
    ],
)
def test_a_host_is_read_as_a_resolver_looks_it_up(host, expected):
    assert canonical_host(host) == expected


@pytest.mark.parametrize(
    "host",
    [
        None,
        "",
        ".",
        ".api.ibkr.com",
        "api..ibkr.com",
        "a\u2024\u2024b.com",
        "a" * 64 + ".com",
        ".".join(["a" * 60] * 5),  # over 253
        "not:an:address",
    ],
)
def test_a_host_no_resolver_could_look_up_has_no_form(host):
    assert canonical_host(host) is None


@pytest.mark.parametrize(
    ("host", "differs"),
    [
        ("stra\u00dfe.example", True),
        ("\u03b1\u03c2.example", True),
        ("\u1e9e.example", True),  # capital sharp s lowers to one
        ("a\u200db.example", True),
        ("b\u00fccher.example", False),
        ("api.ibkr.com", False),
    ],
)
def test_names_the_idna_editions_dial_apart_are_flagged(host, differs):
    assert idna_editions_differ(host) is differs
