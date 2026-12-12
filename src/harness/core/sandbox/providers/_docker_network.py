"""The Docker network a sandbox joins, and the addresses its preview ports
are published on and dialled at."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from typing import Any

import structlog

from src.utils.refusals import refused

logger = structlog.get_logger(__name__)

# The network a container joins when ``network_mode`` is "bridge": a bridge of
# the provider's own on which containers cannot dial each other's addresses
# (no ICC). Docker's default bridge lets every container dial every other one.
# It isolates nothing else: a container still reaches this host, every port
# published on the host's addresses (another sandbox's included), and every
# address the host routes to, private networks and the cloud metadata address
# among them. Only the host's firewall closes those, which is why the bridge's
# interface has a fixed name (``SANDBOX_INTERFACE``) for its rules to match.
SANDBOX_NETWORK = "langalpha-sandbox"
SANDBOX_INTERFACE = "br-langalpha"
_NO_ICC = "com.docker.network.bridge.enable_icc"
_BRIDGE_NAME = "com.docker.network.bridge.name"


async def _ensure_sandbox_network(client: Any) -> str:
    """``SANDBOX_NETWORK``, made if missing; refused if it lets containers
    reach one another, as one made by hand might."""
    from aiodocker.exceptions import DockerError

    try:
        info = await client._query_json(f"networks/{SANDBOX_NETWORK}")
    except DockerError as e:
        if e.status != 404:
            raise
        try:
            await client.networks.create(
                {
                    "Name": SANDBOX_NETWORK,
                    "Driver": "bridge",
                    "CheckDuplicate": True,
                    "Options": {_NO_ICC: "false", _BRIDGE_NAME: SANDBOX_INTERFACE},
                    "Labels": {"langalpha.sandbox": "true"},
                }
            )
            return SANDBOX_NETWORK
        except DockerError as create_error:
            # Another worker made it first.
            if create_error.status != 409:
                raise
        info = await client._query_json(f"networks/{SANDBOX_NETWORK}")
    if (info.get("Options") or {}).get(_NO_ICC) != "false":
        refused(
            logger,
            "sandbox.docker_network",
            "Docker network %s lets containers reach one another, so sandboxes are "
            "refused on it; remove it and the provider makes it again without",
            SANDBOX_NETWORK,
            key=SANDBOX_NETWORK,
        )
        raise RuntimeError(
            f"Docker network {SANDBOX_NETWORK!r} lets containers reach one another; "
            "remove it and the provider makes it again without"
        )
    return SANDBOX_NETWORK


async def _server_gateway(client: Any) -> str | None:
    """The Docker bridge gateway this server reaches the Docker host by, or None.

    A server in a container dials a sandbox's published ports at
    ``host.docker.internal``. Docker Desktop carries that to the host's
    loopback, where the ports are published; a native Linux daemon maps it to
    a bridge's gateway address, which a port published on 127.0.0.1 does not
    answer. Only a private address that is a bridge gateway on this daemon
    counts: it sits on a Docker bridge, so other machines have no route to it.

    Raises:
        Exception: When the daemon does not list its networks, which says
            nothing of whether there is such a gateway.
    """
    loop = asyncio.get_running_loop()
    try:
        found = await loop.getaddrinfo(
            "host.docker.internal", None, family=socket.AF_INET, type=socket.SOCK_STREAM
        )
    except OSError:
        return None  # not in a container, or one without the alias
    if not found:
        return None
    address = str(found[0][4][0])
    networks = await client.networks.list(filters={"driver": ["bridge"]})
    gateways = {
        entry.get("Gateway")
        for network in networks or []
        for entry in ((network.get("IPAM") or {}).get("Config") or [])
    }
    ip = ipaddress.ip_address(address)
    if address in gateways and ip.is_private and not (ip.is_loopback or ip.is_link_local):
        return address
    return None


def _is_loopback(address: str) -> bool:
    try:
        return ipaddress.ip_address(address).is_loopback
    except ValueError:
        return address == "localhost"


def _port_maps(
    info: dict[str, Any], proxy_ports: list[int], server_address: str | None
) -> tuple[dict[int, int], dict[int, int]]:
    """The host ports Docker picked for *proxy_ports*, from an inspect; none
    while stopped. A port published on *server_address* too gets a host port
    on each: the first map takes the first on any other address, the second
    the one on *server_address*, and is empty without one."""
    bindings = info.get("NetworkSettings", {}).get("Ports") or {}
    host_map: dict[int, int] = {}
    server_map: dict[int, int] = {}
    for port in proxy_ports:
        for bound in bindings.get(f"{port}/tcp") or []:
            if not bound.get("HostPort"):
                continue
            on_server = server_address is not None and bound.get("HostIp") == server_address
            (server_map if on_server else host_map).setdefault(port, int(bound["HostPort"]))
    return host_map, server_map
