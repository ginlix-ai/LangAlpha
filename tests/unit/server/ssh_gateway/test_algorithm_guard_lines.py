"""A handshake the gateway refuses for want of an algorithm in common is a
``[guard:ssh_gateway.*]`` line naming the client and both lists."""

from __future__ import annotations

import asyncio
import logging

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway import algorithms
from src.server.ssh_gateway.server import Gateway

from tests.unit.server.ssh_gateway.gateway_fakes import KEX, TUNNEL


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _lines(caplog, name: str) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING
        and r.getMessage().startswith(f"[guard:{name}]")
    ]


async def _handshake(tunnels, caplog, **client) -> None:
    key = generate_client_key("machine")
    tunnels.tunnel_rows = {TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}}
    gateway = Gateway(object())  # type: ignore[arg-type]
    acceptor = await gateway._listen(
        asyncssh.generate_private_key("ecdsa-sha2-nistp384"),
        GatewayAddress("127.0.0.1", 0),
        KEX,
        dialer=False,
    )
    try:
        with caplog.at_level(logging.INFO, logger=algorithms.__name__):
            with pytest.raises((asyncssh.Error, OSError)):
                async with asyncssh.connect(
                    "127.0.0.1",
                    acceptor.get_port(),
                    username=TUNNEL,
                    client_keys=[asyncssh.import_private_key(key.private_key)],
                    client_version="OpenSSH_6.6",
                    known_hosts=None,
                    agent_path=None,
                    config=None,
                    connect_timeout=5,
                    **client,
                ):
                    pass
            await _until_refused(caplog)
    finally:
        acceptor.close()


async def _until_refused(caplog) -> None:
    """Waits for the gateway's side of the failed handshake to log its
    refusal. The bound only stops a hang."""
    async with asyncio.timeout(10):
        while not any(
            r.getMessage().startswith("[guard:ssh_gateway.") for r in caplog.records
        ):
            await asyncio.sleep(0.01)


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
async def test_a_client_with_no_key_exchange_in_common_is_logged(tunnels, caplog):
    await _handshake(tunnels, caplog, kex_algs=["diffie-hellman-group14-sha256"])

    [line] = _lines(caplog, "ssh_gateway.kex")
    assert "127.0.0.1" in line
    assert "offered [diffie-hellman-group14-sha256]" in line
    assert KEX[0] in line
    assert "OpenSSH_6.6" in line


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
async def test_a_client_with_no_cipher_in_common_is_logged(tunnels, caplog):
    await _handshake(tunnels, caplog, encryption_algs=["aes192-ctr"])

    [line] = _lines(caplog, "ssh_gateway.cipher")
    assert "offered [aes192-ctr]" in line


def test_a_connection_closed_before_the_lists_were_sent_logs_nothing(caplog):
    class _Conn:
        _client_kexinit = b""
        _server_kexinit = b""

    with caplog.at_level(logging.INFO, logger=algorithms.__name__):
        algorithms.log_unshared(_Conn(), None)  # type: ignore[arg-type]

    assert not caplog.records
