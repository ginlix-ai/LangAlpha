"""Whose sign-in service an OAuth endpoint is, among the connector families.

A token a family's authorization server issues is a credential of that
family's members (a brokerage account, say), and only a member's own
connector runs under the family's rules. So a sign-in whose authorization,
token or registration endpoint is at a family's sign-in service is taken only
for a server that is one of that family's members.

The families record their members' server addresses. An endpoint is taken for
a family's when the family claims its address outright (``member_for_url``),
or when its host shares a registrable domain (eTLD+1) with one of the family's
member addresses: the provider that runs ``api.example.com`` runs every host
under ``example.com``. A sign-in service on a domain of its own is recognised
once the family records its address.

The authorization server may split its endpoints across hosts; nothing here
asks them to share an origin with each other or with the server.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Iterable, Mapping
from typing import Any
from urllib.parse import urlsplit

from tld import get_fld

from src.server.services import connector_families
from src.utils.hosts import canonical_host

# The metadata members a sign-in sends something to: the browser to the first,
# the code and the client's secret to the other two.
SIGN_IN_ENDPOINTS = (
    "authorization_endpoint",
    "token_endpoint",
    "registration_endpoint",
)


def _host(url: str | None) -> str | None:
    if not url:
        return None
    try:
        return canonical_host(urlsplit(url).hostname)
    except ValueError:
        return None


def _site(host: str) -> str:
    """The registrable domain (eTLD+1) of ``host``; an address is its own.

    A name under no listed suffix falls to the list's default rule, which
    makes its last label the suffix, as browsers do.
    """
    try:
        ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        pass
    else:
        return host
    return get_fld(host, fix_protocol=True, fail_silently=True) or ".".join(
        host.split(".")[-2:]
    )


def _owner(endpoint: str) -> tuple[connector_families.ConnectorFamily, str] | None:
    """The family whose sign-in service ``endpoint`` is at, with the label of
    the member it was matched by; None when no family's is."""
    host = _host(endpoint)
    if host is None:
        return None
    site = _site(host)
    registry = connector_families.registry()
    # Families whose pack does not run too: no server can be their member here,
    # so their sign-in services are refused to every server.
    for family in (*registry.running, *(family for _, family in registry.absent)):
        presets = family.presets()
        member = family.member_for_url(endpoint)
        if member is not None:
            preset = presets.get(member)
            return family, preset.label if preset is not None else member
        for preset in presets.values():
            preset_host = _host(preset.url)
            if preset_host is None:
                continue
            if preset_host == host or _site(preset_host) == site:
                return family, preset.label
    return None


def foreign_sign_in(server_url: str | None, endpoints: Iterable[Any]) -> str | None:
    """Why a sign-in at ``endpoints`` cannot run for the server at
    ``server_url``, in words the page shows as sent; None when it can.

    It can when no endpoint is at a family's sign-in service, or when the
    server is itself a member of the family whose service it is.
    """
    member = connector_families.member_for_url(server_url)
    own = connector_families.family_of(member) if member is not None else None
    for endpoint in endpoints:
        if not endpoint:
            continue
        found = _owner(str(endpoint))
        if found is None:
            continue
        family, label = found
        if own is not None and own.name == family.name:
            continue
        return (
            f"This server asks to sign in at {label}'s sign-in service, and only "
            f"{label}'s own connector may."
        )
    return None


def foreign_sign_in_for(
    server_url: str | None, as_metadata: Mapping[str, Any]
) -> str | None:
    """``foreign_sign_in`` over the endpoints of stored metadata."""
    return foreign_sign_in(
        server_url, (as_metadata.get(field) for field in SIGN_IN_ENDPOINTS)
    )


def endpoint_hosts(as_metadata: Mapping[str, Any]) -> list[str | None]:
    """The hosts of the sign-in endpoints, for a log line that must not quote
    a whole URL."""
    return [_host(as_metadata.get(field)) for field in SIGN_IN_ENDPOINTS]
