"""IPv6 ranges Python counts as global that no machine a user brings is at.

Site-local (deprecated, still routed where a network configured it), SRv6
segment identifiers and the discard-only prefix are not public, as the egress
guard has them, so a server that dials only public addresses refuses them
however the user writes the address.
"""

import asyncio

import pytest

from harness.core.sandbox.providers._ssh_connect import (
    dial_addresses,
    is_public_address,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError


@pytest.mark.parametrize(
    "address",
    [
        "fec0::1",  # site-local
        "fec0:0:0:1::5",
        "5f00::1",  # SRv6 SIDs
        "100:0:0:1::1",  # discard-only dummy prefix
    ],
)
def test_ranges_python_calls_global_are_not_public(address):
    assert not is_public_address(address)


@pytest.mark.parametrize("host", ["fec0::5", "[5f00::5]"])
def test_a_dial_refuses_them_where_only_public_addresses_are(host):
    with pytest.raises(SSHConnectError) as e:
        asyncio.run(dial_addresses(host, 22, allow_private=False))
    assert e.value.code == "private_address"


def test_a_public_ipv6_address_still_passes():
    assert is_public_address("2a0e:5ec0:88::21")
