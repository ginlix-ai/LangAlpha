"""The networks an operator lists for its own built-ins, as the pin reads them.

A listed network lets the relay dial a private address, and over http, for a
built-in the operator declared. What must hold whatever the list says: every
address a name resolves to is on one side of it, link-local is never dialled,
and loopback only when listed.
"""

from __future__ import annotations

import ipaddress
import socket
from unittest.mock import patch

import pytest

from harness.config.core import MCPConfig
from src.utils.egress_guard import EgressBlockedError, overlaps_never_listed, pin_public_url

PRIVATE = (ipaddress.ip_network("10.0.0.0/8"),)
LOOPBACK = (ipaddress.ip_network("127.0.0.0/8"),)
PUBLIC_IP = "93.184.216.34"


def _resolving(*addresses: str):
    def _getaddrinfo(host, port, *args, **kwargs):
        return [
            (
                socket.AF_INET6 if ":" in a else socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                (a, port),
            )
            for a in addresses
        ]

    return patch("socket.getaddrinfo", _getaddrinfo)


@pytest.mark.asyncio
async def test_http_only_inside_listed_network():
    with _resolving("10.0.0.5"):
        pinned = await pin_public_url(
            "http://warehouse.example.com:9091/mcp", allowed_networks=PRIVATE
        )
    assert pinned.url == "http://10.0.0.5:9091/mcp"
    assert pinned.authority == "warehouse.example.com:9091"

    with _resolving(PUBLIC_IP), pytest.raises(EgressBlockedError, match="https outside"):
        await pin_public_url("http://warehouse.example.com/mcp", allowed_networks=PRIVATE)
    with pytest.raises(EgressBlockedError, match="requires https"):
        await pin_public_url("http://10.0.0.5/mcp")


@pytest.mark.asyncio
async def test_listed_network_admits_only_itself():
    with _resolving("192.168.1.9"), pytest.raises(EgressBlockedError, match="non-global"):
        await pin_public_url("https://warehouse.example.com/mcp", allowed_networks=PRIVATE)
    # A public name over https is what every grant reaches, list or none.
    with _resolving(PUBLIC_IP):
        pinned = await pin_public_url("https://vendor.example.com/mcp", allowed_networks=PRIVATE)
    assert pinned.ip == PUBLIC_IP


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "addresses",
    [("10.0.0.5", PUBLIC_IP), ("10.0.0.5", "192.168.1.9"), ("10.0.0.5", "::1")],
)
async def test_name_resolving_partly_outside_list_refused(addresses):
    with _resolving(*addresses), pytest.raises(EgressBlockedError):
        await pin_public_url("http://warehouse.example.com/mcp", allowed_networks=PRIVATE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address", ["169.254.169.254", "fe80::1", "::ffff:169.254.169.254", "64:ff9b::a9fe:a9fe"]
)
async def test_link_local_refused_even_when_listed(address):
    wide = (
        ipaddress.ip_network("128.0.0.0/1"),
        ipaddress.ip_network("::ffff:0:0/96"),
        ipaddress.ip_network("64:ff9b::/96"),
        ipaddress.ip_network("fe80::/64"),
        ipaddress.ip_network("169.254.0.0/17"),
    )
    with _resolving(address), pytest.raises(EgressBlockedError, match="link-local"):
        await pin_public_url("http://meta.example.com/", allowed_networks=wide)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address",
    ["fd00:ec2::254", "fd20:ce::254", "100.100.100.200", "::ffff:100.100.100.200"],
    ids=["aws ipv6", "gcp ipv6", "alibaba", "alibaba mapped"],
)
async def test_metadata_off_link_local_refused_even_when_listed(address, monkeypatch, caplog):
    # Some clouds answer metadata outside link-local; a list wide enough to
    # hold one is valid, but never reaches it.
    monkeypatch.setattr("src.utils.refusals._seen", {})
    wide = (
        ipaddress.ip_network("fd00::/8"),
        ipaddress.ip_network("100.64.0.0/10"),
        ipaddress.ip_network("::ffff:100.64.0.0/106"),
    )
    assert MCPConfig(private_networks=["fd00::/8", "100.64.0.0/10"]).allowed_networks
    with _resolving(address), pytest.raises(EgressBlockedError, match="metadata"):
        await pin_public_url("http://meta.example.com/", allowed_networks=wide)
    assert any(
        r.getMessage().startswith("[guard:egress.destination]") and "meta.example.com" in r.getMessage()
        for r in caplog.records
    )
    with _resolving("fd00:ec2::5"):
        pinned = await pin_public_url("http://warehouse.example.com/", allowed_networks=wide)
    assert pinned.ip == "fd00:ec2::5"


@pytest.mark.parametrize(
    "written",
    ["169.254.0.0/16", "169.254.169.254/32", "0.0.0.0/0", "fe80::/10", "::/0", "::ffff:0:0/96"],
)
def test_a_list_reaching_link_local_is_refused(written):
    assert overlaps_never_listed(ipaddress.ip_network(written))
    with pytest.raises(ValueError, match="link-local"):
        MCPConfig(private_networks=[written])


def test_a_list_names_networks_exactly():
    with pytest.raises(ValueError, match="not a network"):
        MCPConfig(private_networks=["10.0.0.5/8"])
    assert MCPConfig(private_networks=["10.0.0.0/8", "127.0.0.1/32"]).allowed_networks == (
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("127.0.0.1/32"),
    )


@pytest.mark.asyncio
async def test_loopback_only_when_listed():
    with pytest.raises(EgressBlockedError):
        await pin_public_url("http://127.0.0.1:9091/mcp", allowed_networks=PRIVATE)
    pinned = await pin_public_url("http://127.0.0.1:9091/mcp", allowed_networks=LOOPBACK)
    assert pinned.url == "http://127.0.0.1:9091/mcp"


@pytest.mark.asyncio
async def test_dns_answer_change_after_pin_not_followed():
    with _resolving("10.0.0.5"):
        pinned = await pin_public_url(
            "http://warehouse.example.com:9091/mcp", allowed_networks=PRIVATE
        )
    # What a later answer says is never read: the request goes to the address
    # pinned, under the name it was pinned for.
    with _resolving("169.254.169.254"):
        url, headers, extensions = pinned.pinned_kwargs({"authorization": "Bearer t"})
    assert url == "http://10.0.0.5:9091/mcp"
    assert headers["Host"] == "warehouse.example.com:9091"
    assert extensions == {"sni_hostname": "warehouse.example.com"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address",
    ["2002:a9fe:a9fe::1", "2001:0:5ef5:79fd::5601:5601"],
    ids=["6to4", "teredo client"],
)
async def test_six_to_four_and_teredo_carry_no_link_local_past_the_floor(address):
    wide = (ipaddress.ip_network("2000::/3"),)
    with _resolving(address), pytest.raises(EgressBlockedError, match="link-local"):
        await pin_public_url("http://meta.example.com/", allowed_networks=wide)


@pytest.mark.parametrize("written", ["2000::/3", "2002::/16", "2001::/32", "64:ff9b:1::/48"])
def test_a_list_reaching_a_range_that_carries_ipv4_is_refused(written):
    with pytest.raises(ValueError, match="6to4, Teredo"):
        MCPConfig(private_networks=[written])


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["%0", "%25eth0"], ids=["numeric", "named"])
async def test_a_literal_with_a_scope_id_is_refused_whatever_the_list(scope):
    # A scope id changes how an address compares, not where it goes.
    wide = (ipaddress.ip_network("fd00::/8"),)
    with pytest.raises(EgressBlockedError, match="scope"):
        await pin_public_url(f"http://[fd00:ec2::254{scope}]/", allowed_networks=wide)
    with pytest.raises(EgressBlockedError, match="scope"):
        await pin_public_url(f"https://[2001:db8::1{scope}]/", allow_non_global=True)


@pytest.mark.asyncio
async def test_a_name_resolving_to_a_scoped_address_is_refused(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    wide = (ipaddress.ip_network("fd00::/8"),)
    with _resolving("fd00:ec2::254%0"), pytest.raises(EgressBlockedError, match="scope"):
        await pin_public_url("http://meta.example.com/", allowed_networks=wide)
    assert any(
        r.getMessage().startswith("[guard:egress.destination]") and "scope id" in r.getMessage()
        for r in caplog.records
    )


def test_never_listed_compares_by_value_whatever_the_scope():
    from src.utils.egress_guard import never_listed

    scoped = ipaddress.ip_address("fd00:ec2::254%0")
    assert never_listed(scoped)
