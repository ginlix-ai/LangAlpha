"""The key exchange and cipher lists the gateway offers."""

from __future__ import annotations

import asyncio
import logging

import asyncssh
import pytest

from harness.core.sandbox.providers._ssh_algorithms import CLIENT_ALGORITHMS
from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.ssh_gateway import algorithms, server
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway.server import Gateway


from tests.unit.server.ssh_gateway.gateway_fakes import (
    TUNNEL,
    KEX,
    _until,
)


class TestPostQuantum:
    """The gateway listens only with an ML-KEM key exchange to offer, and says
    of each login which key exchange it agreed, warning on a classical one."""

    def test_the_hybrids_lead_and_every_earlier_algorithm_follows(self):
        """A tunnel client that logged in before still does: every key
        exchange and cipher the gateway offered then is offered after the
        stronger ones."""
        kex = algorithms.kex_algs()
        ciphers = list(algorithms.ENCRYPTION_ALGS)
        before_kex = (
            "mlkem768x25519-sha256",
            "curve25519-sha256",
            "curve25519-sha256@libssh.org",
            "ecdh-sha2-nistp256",
        )
        before_ciphers = (
            "chacha20-poly1305@openssh.com",
            "aes256-gcm@openssh.com",
            "aes128-gcm@openssh.com",
            "aes256-ctr",
            "aes128-ctr",
        )

        assert kex[:2] == ["mlkem1024nistp384-sha384", "mlkem768x25519-sha256"]
        assert set(before_kex) <= set(kex)
        assert kex.index("curve25519-sha256") < kex.index("ecdh-sha2-nistp256")
        assert set(before_ciphers) <= set(ciphers)
        assert ciphers.index("aes256-gcm@openssh.com") < ciphers.index(
            "aes128-gcm@openssh.com"
        )
        assert ciphers.index("aes256-ctr") < ciphers.index("aes128-ctr")

    def test_without_ml_kem_it_refuses_to_listen(self, monkeypatch):
        monkeypatch.setattr(
            algorithms,
            "get_kex_algs",
            lambda: [b"curve25519-sha256", b"ecdh-sha2-nistp384"],
        )

        with pytest.raises(RuntimeError, match="ML-KEM"):
            algorithms.kex_algs()

    def test_without_ml_kem_the_process_exits_non_zero(self, monkeypatch, caplog):
        monkeypatch.setattr(algorithms, "get_kex_algs", lambda: [b"curve25519-sha256"])
        monkeypatch.setattr(server, "configure_logging", lambda: None)
        monkeypatch.setattr(server, "encryption_configured", lambda: True)
        monkeypatch.setattr(
            server, "_run", lambda _kex: pytest.fail("the gateway went on to start")
        )

        with caplog.at_level(logging.ERROR, logger=server.__name__):
            with pytest.raises(SystemExit) as exited:
                server.main()

        assert exited.value.code == 1
        assert "ML-KEM" in caplog.text

    @pytest.mark.needs_host("loopback")
    @pytest.mark.asyncio
    @pytest.mark.enable_socket  # a loopback listener, nothing beyond it
    @pytest.mark.parametrize(
        "client_kex,agreed,level",
        [
            (CLIENT_ALGORITHMS["kex_algs"], "mlkem1024nistp384-sha384", logging.INFO),
            (
                ["mlkem768x25519-sha256", "curve25519-sha256"],
                "mlkem768x25519-sha256",
                logging.INFO,
            ),
            (["curve25519-sha256"], "curve25519-sha256", logging.WARNING),
        ],
        ids=["our-client", "openssh-9.9", "openssh-9.8"],
    )
    async def test_each_login_says_how_it_is_protected(
        self, tunnels, caplog, client_kex, agreed, level
    ):
        key = generate_client_key("machine")
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}
        }
        gateway = Gateway(object())  # type: ignore[arg-type]
        acceptor = await gateway._listen(
            asyncssh.generate_private_key("ecdsa-sha2-nistp384"),
            GatewayAddress("127.0.0.1", 0),
            KEX,
            dialer=False,
        )
        try:
            with caplog.at_level(logging.INFO, logger=algorithms.__name__):
                async with asyncssh.connect(
                    "127.0.0.1",
                    acceptor.get_port(),
                    username=TUNNEL,
                    client_keys=[asyncssh.import_private_key(key.private_key)],
                    client_version="OpenSSH_9.8",
                    known_hosts=None,
                    agent_path=None,
                    config=None,
                    connect_timeout=5,
                    kex_algs=client_kex,
                ):
                    await asyncio.wait_for(_until(lambda: TUNNEL in gateway._logins), 10)
        finally:
            acceptor.close()

        [record] = [r for r in caplog.records if "logged in" in r.getMessage()]
        assert record.levelno == level
        assert f"Tunnel {TUNNEL}" in record.getMessage()
        assert agreed in record.getMessage()
        assert "SSH-2.0-OpenSSH_9.8" in record.getMessage()
