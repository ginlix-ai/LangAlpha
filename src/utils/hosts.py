"""The one spelling of a host name that decisions about it are made on.

A URL can name one host many ways: upper case, a trailing dot, the full stops
IDNA reads as dots (U+3002, U+FF0E, U+FF61), fullwidth letters. A resolver
looks every one of them up as the same name, so a check that compares host
text has to compare this form or it is answering about a different string
than the one that gets dialled.
"""

from __future__ import annotations

import ipaddress
import re
from typing import Any
from urllib.parse import urlsplit

from tld import get_fld

__all__ = [
    "canonical_host",
    "canonical_host_of",
    "host_of",
    "idna_editions_differ",
    "is_ip_address",
    "registrable_domain",
]

# The separators IDNA treats as a label dot (RFC 3490 §3.1).
_DOTS = re.compile("[.\u3002\uff0e\uff61]")

# The characters IDNA 2003 maps away (or to ASCII) and IDNA 2008 keeps, so a
# name holding one is looked up as two different hosts depending on the client
# (UTS #46 "deviation" characters).
_DEVIATIONS = frozenset("\u00df\u03c2\u200c\u200d")

_MAX_NAME = 253


def canonical_host(host: str | None) -> str | None:
    """``host`` as a resolver looks it up, or None when it names no host.

    A name comes back as its IDNA A-label (the standard library's codec, the
    one Python's own resolver applies), lower case, with no trailing dot. An IP
    literal comes back as written apart from case, bracketed or not as given.

    None means no resolver could look the name up at all: an empty or
    over-long label, a code point IDNA refuses, or a colon in something that is
    not an IPv6 address. Callers deciding what a host is must treat None as
    unknown, never as a match for anything.
    """
    if not host:
        return None
    inner = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    if ":" in inner:
        try:
            ipaddress.IPv6Address(inner)
        except ValueError:
            return None
        return host.lower()

    labels = _DOTS.split(host)
    while labels and not labels[-1]:
        labels.pop()
    if not labels or not all(labels):
        return None
    try:
        name = ".".join(labels).encode("idna").decode("ascii")
    except UnicodeError:
        return None
    # Compatibility mapping can turn a character into a dot, so the encoded
    # name is checked for empty labels again.
    name = name.lower().rstrip(".")
    if not name or ".." in name or name.startswith(".") or len(name) > _MAX_NAME:
        return None
    return name


def idna_editions_differ(host: str) -> bool:
    """Whether clients following IDNA 2003 and IDNA 2008 dial different hosts
    for ``host``, so no single form of it can be checked."""
    return any(c in _DEVIATIONS for c in host.lower())


def host_of(url: Any) -> str | None:
    """The host a URL names as written, for a log line or a record: never its
    userinfo, path or query, and None for anything that does not parse. Never
    raises."""
    try:
        return urlsplit(str(url)).hostname if url else None
    except Exception:
        return None


def canonical_host_of(url: str | None) -> str | None:
    """:func:`canonical_host` of the host ``url`` names, so every spelling of
    a host is that host; None when it names none."""
    if not url:
        return None
    try:
        return canonical_host(urlsplit(url).hostname)
    except ValueError:
        return None


def is_ip_address(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


def registrable_domain(host: str) -> str:
    """The site (eTLD+1) a browser scopes ``host``'s cookies to; an address is
    its own.

    A name under no listed suffix falls to the list's default rule, which
    makes its last label the suffix, as browsers do.
    """
    if is_ip_address(host):
        return host
    return get_fld(host, fix_protocol=True, fail_silently=True) or ".".join(
        host.split(".")[-2:]
    )
