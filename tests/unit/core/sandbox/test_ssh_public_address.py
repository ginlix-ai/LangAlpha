"""Which addresses the server dials, while private ones are allowed and not.

An IPv6 form that carries an IPv4 address is judged by that address, so a
user cannot reach the server's own network, or the cloud's metadata service,
by writing an IPv4 address the IPv6 way. Link-local and the metadata
services stay out of reach where private addresses are allowed.
"""

import asyncio
import socket

import pytest

from harness.core.sandbox.providers._ssh_connect import (
    dial_addresses,
    is_never_dialed,
    is_public_address,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError


@pytest.mark.parametrize(
    ("address", "public"),
    [
        ("8.8.8.8", True),
        ("2606:4700::1111", True),
        ("10.0.0.5", False),
        ("127.0.0.1", False),
        ("169.254.169.254", False),
        ("fe80::1", False),
        ("ff02::1", False),
        ("::ffff:169.254.169.254", False),  # IPv4-mapped
        ("64:ff9b::a9fe:a9fe", False),  # NAT64
        ("::a9fe:a9fe", False),  # IPv4-compatible
        ("::ffff:0:a9fe:a9fe", False),  # IPv4-translated (SIIT)
        ("::ffff:0:808:808", True),
        ("::7f00:1", False),
        ("::808:808", True),
    ],
)
def test_an_address_is_judged_by_the_ipv4_it_carries(address, public):
    assert is_public_address(address) is public


@pytest.mark.parametrize(
    ("address", "never"),
    [
        ("169.254.169.254", True),
        ("169.254.170.2", True),
        ("fe80::1", True),
        ("fe80::1%eth0", True),
        ("fd00:ec2::254", True),  # metadata, though not link-local
        ("100.100.100.200", True),  # metadata, though not link-local
        ("::ffff:169.254.169.254", True),  # IPv4-mapped
        ("::ffff:100.100.100.200", True),
        ("::ffff:0:a9fe:a9fe", True),  # IPv4-translated (SIIT)
        ("64:ff9b::a9fe:a9fe", True),  # NAT64
        ("::a9fe:a9fe", True),  # IPv4-compatible
        ("2002:a9fe:a9fe::1", True),  # 6to4
        ("0.0.0.0", True),
        ("::", True),
        ("224.0.0.1", True),
        ("10.0.0.5", False),
        ("192.168.1.20", False),
        ("100.64.0.1", False),  # CGNAT, where a VPN may put machines
        ("fd00::5", False),
        ("127.0.0.1", False),
        ("::1", False),
        ("8.8.8.8", False),
    ],
)
def test_link_local_and_metadata_are_never_dialed(address, never):
    assert is_never_dialed(address) is never


def _resolving_to(monkeypatch, *addresses: str) -> None:
    async def getaddrinfo(host, port, **_):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in addresses
        ]

    monkeypatch.setattr(
        asyncio.get_running_loop(), "getaddrinfo", getaddrinfo, raising=False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "host", ["169.254.169.254", "[fe80::1]", "fd00:ec2::254", "::ffff:169.254.169.254"]
)
async def test_private_addresses_allowed_still_refuse_metadata(host):
    with pytest.raises(SSHConnectError) as caught:
        await dial_addresses(host, 22, allow_private=True)

    assert caught.value.code == "private_address"


@pytest.mark.asyncio
async def test_private_addresses_allowed_still_refuse_a_name_for_metadata(monkeypatch):
    """The name is resolved here rather than by the connect, so one that points
    at the metadata service, beside an address that may be dialed or alone,
    is caught before any connection."""
    _resolving_to(monkeypatch, "192.168.1.20", "169.254.169.254")

    with pytest.raises(SSHConnectError) as caught:
        await dial_addresses("metadata.example", 22, allow_private=True)

    assert caught.value.code == "private_address"


@pytest.mark.asyncio
async def test_private_addresses_allowed_dial_what_the_name_resolved_to(monkeypatch):
    _resolving_to(monkeypatch, "192.168.1.20", "10.0.0.5")

    assert await dial_addresses("nas.lan", 22, allow_private=True) == [
        "192.168.1.20",
        "10.0.0.5",
    ]
    assert await dial_addresses("127.0.0.1", 22, allow_private=True) == ["127.0.0.1"]
