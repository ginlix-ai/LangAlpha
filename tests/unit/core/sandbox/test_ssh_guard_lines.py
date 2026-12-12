"""The SSH client's refusals, each a ``[guard:`` line an operator can grep for."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncssh
import pytest
from asyncssh.packet import Byte, NameList
from structlog.testing import capture_logs

from harness.core.sandbox.providers import _ssh_connect
from harness.core.sandbox.providers._ssh_algorithms import (
    CLIENT_ALGORITHMS,
    HOST_KEY_ALGS,
)
from harness.core.sandbox.providers._ssh_connect import SSHTarget
from harness.core.sandbox.providers._ssh_connect_errors import (
    Handshake,
    connect_error,
)
from harness.core.sandbox.providers._ssh_transport import HostFacts, Link
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.providers.ssh_runtime import SSHRuntime


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _lines(logs: list[dict], name: str) -> list[str]:
    return [
        e["event"]
        for e in logs
        if e["log_level"] == "warning" and e["event"].startswith(f"[guard:{name}]")
    ]


def _kexinit(*lists: list[str]) -> bytes:
    return (
        Byte(20)
        + bytes(16)
        + b"".join(NameList([n.encode() for n in names]) for names in lists)
    )


def _ours() -> bytes:
    a = CLIENT_ALGORITHMS
    return _kexinit(
        a["kex_algs"],
        list(HOST_KEY_ALGS),
        a["encryption_algs"],
        a["encryption_algs"],
        a["mac_algs"],
        a["mac_algs"],
        a["compression_algs"],
        a["compression_algs"],
    )


def _theirs(kex=("curve25519-sha256",), host=("ssh-ed25519",)) -> bytes:
    cipher, mac = ["aes256-ctr"], ["hmac-sha2-256"]
    return _kexinit(list(kex), list(host), cipher, cipher, mac, mac, ["none"], ["none"])


class _Handshaken:
    def __init__(self, server: bytes, version: str, sig_algs: set[bytes] | None = None):
        self._client_kexinit = _ours()
        self._server_kexinit = server
        self._version = version
        if sig_algs is not None:
            self._server_sig_algs = sig_algs

    def get_extra_info(self, name: str, default: object = None) -> object:
        return self._version if name == "server_version" else default


def _shaken(conn) -> Handshake:
    handshake = Handshake()
    handshake.connection_made(conn)  # type: ignore[arg-type]
    return handshake


def _target(**fields) -> SSHTarget:
    return SSHTarget(
        **{
            "host": "box.example",
            "port": 2200,
            "username": "alex",
            "host_key": None,
            "key_owner": "u1",
            "allow_private": True,
            **fields,
        }
    )


class TestAlgorithms:
    def test_a_key_exchange_in_common_with_none_names_the_peer_and_both_lists(self):
        conn = _Handshaken(
            _theirs(kex=("diffie-hellman-group1-sha1",)), "SSH-2.0-OpenSSH_6.6.1p1"
        )

        with capture_logs() as logs:
            failure = connect_error(
                _target(), asyncssh.ConnectionLost("lost"), _shaken(conn)
            )

        assert failure.code == "unsupported"
        [line] = _lines(logs, "ssh.kex")
        assert "box.example port 2200" in line
        assert "offered [diffie-hellman-group1-sha1]" in line
        assert CLIENT_ALGORITHMS["kex_algs"][0] in line
        assert "CLIENT_ALGORITHMS" in line and "KexAlgorithms" in line
        assert "OpenSSH_6.6.1p1" in line

    def test_a_host_key_type_in_common_with_none_has_its_own_guard(self):
        conn = _Handshaken(_theirs(host=("ssh-rsa",)), "SSH-2.0-OpenSSH_6.6.1p1")

        with capture_logs() as logs:
            connect_error(_target(), asyncssh.ConnectionLost("lost"), _shaken(conn))

        [line] = _lines(logs, "ssh.host_key_algorithm")
        assert "offered [ssh-rsa]" in line

    def test_a_refusal_before_the_peer_offer_arrived_says_so(self):
        exc = asyncssh.KeyExchangeFailed("No matching encryption algorithm found")

        with capture_logs() as logs:
            failure = connect_error(_target(), exc, Handshake())

        assert failure.code == "unsupported"
        [line] = _lines(logs, "ssh.cipher")
        assert "box.example port 2200" in line
        assert "was not received" in line

    def test_a_lost_connection_with_algorithms_in_common_logs_no_guard(self):
        conn = _Handshaken(_theirs(), "SSH-2.0-OpenSSH_9.6p1")

        with capture_logs() as logs:
            failure = connect_error(
                _target(), asyncssh.ConnectionLost("lost"), _shaken(conn)
            )

        assert failure.code == "unreachable"
        assert not [e for e in logs if e["event"].startswith("[guard:")]

    def test_the_line_names_the_tunnel_when_reached_through_one(self):
        conn = _Handshaken(_theirs(kex=("diffie-hellman-group1-sha1",)), "")

        with capture_logs() as logs:
            connect_error(
                _target(tunnel="t-1"), asyncssh.ConnectionLost("lost"), _shaken(conn)
            )

        [line] = _lines(logs, "ssh.kex")
        assert "through tunnel t-1" in line


class TestHostKey:
    def test_a_host_key_that_does_not_match_the_pin_is_logged(self):
        with capture_logs() as logs:
            failure = connect_error(
                _target(), asyncssh.HostKeyNotVerifiable("mismatch"), Handshake()
            )

        assert failure.code == "host_key_mismatch"
        [line] = _lines(logs, "ssh.host_key")
        assert "box.example port 2200" in line

    def test_a_pinned_key_type_no_longer_offered_is_logged(self):
        conn = _Handshaken(_theirs(host=("ecdsa-sha2-nistp256",)), "SSH-2.0-OpenSSH_9.6p1")
        # Pinned, the client asks for the pinned key's type alone.
        conn._client_kexinit = _theirs(host=("ssh-ed25519",))
        target = _target(host_key="ssh-ed25519 AAAA")

        with capture_logs() as logs:
            failure = connect_error(
                target, asyncssh.ConnectionLost("lost"), _shaken(conn)
            )

        assert failure.code == "host_key_mismatch"
        [line] = _lines(logs, "ssh.host_key")
        assert "no longer offers" in line

    def test_a_pinned_key_too_weak_to_ask_for_is_logged(self):
        weak = SimpleNamespace(sig_algorithms=[b"ssh-dss"], get_algorithm=lambda: "ssh-dss")

        with capture_logs() as logs:
            with pytest.raises(SSHConnectError):
                _ssh_connect._pinned_host_key_algs(
                    [weak],  # type: ignore[list-item]
                    where="box.example port 2200",
                )

        [line] = _lines(logs, "ssh.host_key_algorithm")
        assert "box.example port 2200" in line and "ssh-dss" in line


def test_a_key_refused_for_its_type_is_logged():
    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384")
    conn = _Handshaken(_theirs(), "SSH-2.0-OpenSSH_10.0p2", {b"ssh-ed25519"})

    with capture_logs() as logs:
        failure = connect_error(
            _target(), asyncssh.PermissionDenied("denied"), _shaken(conn), key
        )

    assert failure.code == "key_type_refused"
    [line] = _lines(logs, "ssh.key_type")
    assert "[ssh-ed25519]" in line and "ecdsa-sha2-nistp384" in line


class TestAddress:
    @pytest.mark.parametrize(
        ("host", "allow_private", "says"),
        [
            ("10.0.0.5", False, "allow_private_addresses allows"),
            ("169.254.169.254", True, "never dialed"),
        ],
        ids=["private", "metadata"],
    )
    def test_an_address_refused_by_the_rule_is_logged(self, host, allow_private, says):
        with capture_logs() as logs:
            with pytest.raises(SSHConnectError) as caught:
                asyncio.run(
                    _ssh_connect.dial_addresses(host, 22, allow_private=allow_private)
                )

        assert caught.value.code == "private_address"
        [line] = _lines(logs, "ssh.address")
        assert host in line and says in line

    def test_a_public_address_logs_nothing(self):
        with capture_logs() as logs:
            asyncio.run(
                _ssh_connect.dial_addresses("8.8.8.8", 22, allow_private=False)
            )

        assert not logs


class TestKeyLine:
    @staticmethod
    def _runtime(server_version, login_from=("203.0.113.7",), outcome="updated\n"):
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        runtime = object.__new__(SSHRuntime)
        runtime._id = "c1"
        runtime._target = SimpleNamespace(host="m", label="u@m")
        runtime._login_from = login_from
        runtime._load_key = AsyncMock(return_value=key.export_private_key().decode())
        runtime._run = AsyncMock(return_value=outcome)
        conn = MagicMock()
        conn.get_extra_info.side_effect = lambda name: (
            server_version if name == "server_version" else None
        )
        link = Link(runtime._target, conn)
        link.facts = HostFacts(
            uid=1000,
            user="u",
            home="/home/u",
            os="Linux",
            arch="x86_64",
            client_address="203.0.113.7",
        )
        return runtime, link

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("server_version", "login_from", "outcome", "guard"),
        [
            ("SSH-2.0-OpenSSH_6.6.1p1", (), "current\n", "ssh.key_install_fallback"),
            ("SSH-2.0-dropbear_2025.89", (), "updated\n", "ssh.key_install_fallback"),
            (
                "SSH-2.0-dropbear_2022.83",
                ("203.0.113.7",),
                "updated\n",
                "ssh.login_from_unenforced",
            ),
            ("SSH-2.0-SomeSSH_1.0", ("203.0.113.7",), "updated\n", "ssh.key_line_kept"),
            ("SSH-2.0-OpenSSH_9.6p1", (), "skipped\n", "ssh.key_line_kept"),
        ],
        ids=["old-openssh", "dropbear", "dropbear-login-from", "unknown", "by-hand"],
    )
    async def test_a_line_that_is_not_the_current_one_is_logged(
        self, server_version, login_from, outcome, guard
    ):
        runtime, link = self._runtime(server_version, login_from, outcome)

        with capture_logs() as logs:
            await runtime._ensure_key_line(link)

        [line] = _lines(logs, guard)
        assert "u@m" in line

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("server_version", "login_from"),
        [
            ("SSH-2.0-OpenSSH_9.6p1", ("203.0.113.7",)),
            ("SSH-2.0-LangAlphaHelper_1.0", ("203.0.113.7",)),
            ("SSH-2.0-SomeSSH_1.0", ()),
        ],
        ids=["current", "helper", "unknown-no-login-from"],
    )
    async def test_the_current_line_logs_no_guard(self, server_version, login_from):
        runtime, link = self._runtime(server_version, login_from)

        with capture_logs() as logs:
            await runtime._ensure_key_line(link)

        assert not [e for e in logs if e["event"].startswith("[guard:")]
