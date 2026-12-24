"""What the server's SSH client negotiates, on every connection it makes.

asyncssh's defaults still allow SHA-1 key exchanges and signatures and CBC
ciphers; the client offers none of them, to a machine dialed directly,
through the tunnel gateway, or to the gateway itself, and keeps every other
algorithm after the strongest, for a server with nothing better.
"""

import asyncio

import asyncssh
import pytest
from asyncssh.packet import Byte, NameList
from structlog.testing import capture_logs

from harness.core.sandbox.providers import _ssh_connect
from harness.core.sandbox.providers._ssh_algorithms import (
    CLIENT_ALGORITHMS,
    HOST_KEY_ALGS,
    POST_QUANTUM_KEX,
    negotiated_kex,
    offered,
)
from harness.core.sandbox.providers._ssh_connect import (
    GatewayAccess,
    SSHConnectError,
    SSHTarget,
    _pinned_host_key_algs,
    public_key_of,
)
from harness.core.sandbox.providers._ssh_connect_errors import unmatched
from src.server.ssh_gateway import algorithms as gateway_algorithms

# Broken anywhere they appear: CBC, RC4 and 3DES ciphers, MD5, and GSS, which
# would take the host's own Kerberos credentials.
_BROKEN = ("cbc", "md5", "arcfour", "3des", "blowfish", "cast128", "gss")


def _names() -> list[str]:
    return [
        *CLIENT_ALGORITHMS["kex_algs"],
        *CLIENT_ALGORITHMS["encryption_algs"],
        *CLIENT_ALGORITHMS["mac_algs"],
        *CLIENT_ALGORITHMS["compression_algs"],
        *CLIENT_ALGORITHMS["signature_algs"],
        *HOST_KEY_ALGS,
    ]


def test_no_broken_algorithm_is_offered():
    broken = [name for name in _names() if any(w in name for w in _BROKEN)]

    assert broken == []
    # SHA-1 key exchanges and signatures; HMAC-SHA1 rests on no collision.
    assert not any(name.endswith("-sha1") for name in CLIENT_ALGORITHMS["kex_algs"])
    assert "ssh-rsa" not in HOST_KEY_ALGS
    assert "ssh-rsa" not in CLIENT_ALGORITHMS["signature_algs"]
    assert "ssh-dss" not in HOST_KEY_ALGS
    # "none" is the protocol's name for no compression, and comes first.
    assert CLIENT_ALGORITHMS["compression_algs"][0] == "none"
    assert CLIENT_ALGORITHMS["gss_kex"] is False


def test_key_exchange_prefers_post_quantum_then_curves():
    kex = CLIENT_ALGORITHMS["kex_algs"]
    hybrids = [name for name in kex if name in POST_QUANTUM_KEX]

    # This environment's asyncssh has ML-KEM (pyca/cryptography on OpenSSL 3.5).
    assert any(name.startswith("mlkem") for name in hybrids)
    assert kex[0] in POST_QUANTUM_KEX
    assert kex[: len(hybrids)] == hybrids
    # Then X25519, as asyncssh and OpenSSH order it, ahead of the NIST curves.
    assert kex[len(hybrids)] == "curve25519-sha256"
    assert kex.index("curve25519-sha256") < kex.index("ecdh-sha2-nistp384")
    # Group exchange comes last: the server picks its group, as small as
    # 1024 bits.
    assert kex[-1] == "diffie-hellman-group-exchange-sha256"


@pytest.mark.parametrize(
    "client,server",
    [
        ("kex_algs", gateway_algorithms.kex_algs()),
        ("encryption_algs", gateway_algorithms.ENCRYPTION_ALGS),
        ("mac_algs", gateway_algorithms.MAC_ALGS),
    ],
    ids=["kex", "cipher", "mac"],
)
def test_the_client_and_the_gateway_share_an_algorithm(client, server):
    assert set(CLIENT_ALGORITHMS[client]) & set(server)


def test_asyncssh_takes_every_list():
    """The option names and every algorithm name are ones this asyncssh knows,
    so a connect never fails on its own options."""
    asyncssh.SSHClientConnectionOptions(
        **CLIENT_ALGORITHMS, server_host_key_algs=list(HOST_KEY_ALGS), config=None
    )


def test_names_this_asyncssh_lacks_are_dropped_in_order():
    available = [b"curve25519-sha256", b"ecdh-sha2-nistp256"]

    assert offered(
        (
            "sntrup761x25519-sha512@openssh.com",
            "ecdh-sha2-nistp256",
            "curve25519-sha256",
        ),
        available,
    ) == ["ecdh-sha2-nistp256", "curve25519-sha256"]


def test_a_pinned_rsa_key_is_asked_for_sha2_signatures_only():
    rsa = asyncssh.generate_private_key("ssh-rsa", key_size=2048)
    ed = asyncssh.generate_private_key("ssh-ed25519")

    algs = _pinned_host_key_algs([rsa, ed])

    # RFC 8332 names an RSA key's SHA-2 signatures; ``ssh-rsa`` is SHA-1.
    assert "ssh-rsa" not in algs
    assert set(algs) == {"ssh-ed25519", "rsa-sha2-512", "rsa-sha2-256"}


def test_a_machine_pinned_by_a_dsa_key_alone_is_unsupported():
    dsa = asyncssh.generate_private_key("ssh-dss")

    with pytest.raises(SSHConnectError) as caught:
        _pinned_host_key_algs([dsa])

    assert caught.value.code == "unsupported"


def _check(kwargs: dict) -> None:
    for name, value in CLIENT_ALGORITHMS.items():
        assert kwargs[name] == value, name
    assert "ssh-rsa" not in kwargs["server_host_key_algs"]


@pytest.mark.parametrize("host_key", [False, True], ids=["first-contact", "pinned"])
def test_a_dialed_machine_gets_the_lists(monkeypatch, host_key):
    seen: list[dict] = []
    pinned = asyncssh.generate_private_key("ssh-ed25519")

    async def connect(host, port, **kwargs):
        seen.append(kwargs)
        raise ConnectionRefusedError

    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    target = SSHTarget(
        host="192.168.1.20",
        port=22,
        username="alex",
        host_key=pinned.export_public_key().decode() if host_key else None,
        key_owner="u1",
        allow_private=True,
    )
    key = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    with pytest.raises(SSHConnectError):
        asyncio.run(_ssh_connect.connect(target, key))

    assert len(seen) == 1
    _check(seen[0])


def test_the_gateway_and_a_machine_behind_it_get_the_lists(monkeypatch):
    """The gateway's own login, and the machine's login relayed through it."""
    gateway_key = asyncssh.generate_private_key("ssh-ed25519")
    dialer_key = asyncssh.generate_private_key("ssh-ed25519")
    seen: list[dict] = []

    class _Conn:
        def is_closed(self) -> bool:
            return False

        def get_extra_info(self, name: str, default: object = None) -> object:
            return default

        def abort(self) -> None:
            pass

    async def connect(host, port, **kwargs):
        seen.append(kwargs)
        if "tunnel" in kwargs:
            raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "refused")
        return _Conn()

    async def loader() -> GatewayAccess:
        return GatewayAccess(
            host="gateway.example",
            port=2222,
            host_key=gateway_key.export_public_key().decode(),
            dialer_key=dialer_key.export_private_key().decode(),
        )

    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    monkeypatch.setattr(_ssh_connect, "_gateway_loader", loader)
    target = SSHTarget(
        host="mac",
        port=22,
        username="alex",
        host_key=None,
        key_owner="u1",
        tunnel="5f0c8a52-3b0e-4d43-9d55-9c3c4f1a2b6e",
    )
    key = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    with pytest.raises(SSHConnectError):
        asyncio.run(_ssh_connect.connect(target, key))

    assert len(seen) == 2
    gateway, machine = seen
    _check(gateway)
    assert gateway["server_host_key_algs"] == ["ssh-ed25519"]
    _check(machine)
    assert "tunnel" in machine


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
@pytest.mark.parametrize(
    "offered,kind",
    [
        ({"kex_algs": ["diffie-hellman-group14-sha1"]}, "key exchange"),
        ({"encryption_algs": ["aes128-cbc"]}, "cipher"),
        ({"mac_algs": ["hmac-md5"], "encryption_algs": ["aes256-ctr"]}, "MAC"),
    ],
    ids=["sha1-kex", "cbc", "md5-mac"],
)
async def test_a_server_with_nothing_in_common_is_told_it_is_too_old(offered, kind):
    """Against a real handshake: the lists reach asyncssh, which then finds
    nothing in common with an old server, and its owner is told what the
    server offers and what would do rather than that the machine could not
    be reached."""
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        server_version="OpenSSH_6.6.1p1 Ubuntu-2ubuntu2",
        config=None,
        **offered,
    )
    try:
        port = server.sockets[0].getsockname()[1]
        target = SSHTarget(
            host="127.0.0.1",
            port=port,
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        with pytest.raises(SSHConnectError) as caught:
            await _ssh_connect.connect(target, client_key.export_private_key().decode())
    finally:
        server.close()
        await server.wait_closed()

    failure = caught.value
    assert failure.code == "unsupported"
    assert failure.answered
    assert failure.for_owner == str(failure)
    assert f"(OpenSSH_6.6.1p1) offers no {kind} that" in str(failure)
    assert f"it offers {next(iter(offered.values()))[0]}" in str(failure)
    assert "no longer accepts any of those" in str(failure)
    assert "too old" in str(failure)
    assert "OpenSSH 7.2 or later" in str(failure)


def _kexinit(kex: list[bytes], host_key_types: list[bytes]) -> bytes:
    # SSH_MSG_KEXINIT, its cookie, then the name-lists this reads.
    return Byte(20) + bytes(16) + NameList(kex) + NameList(host_key_types)


class _Handshaken:
    """A connection that got as far as both KEXINITs."""

    def __init__(self, asked: list[bytes], offered: list[bytes]) -> None:
        self._client_kexinit = _kexinit([b"curve25519-sha256"], asked)
        self._server_kexinit = _kexinit([b"curve25519-sha256"], offered)

    def get_extra_info(self, name: str, default: object = None) -> object:
        return "SSH-2.0-OpenSSH_7.1" if name == "server_version" else default


def _target(host_key: str | None = None) -> SSHTarget:
    return SSHTarget(
        host="192.168.1.20",
        port=22,
        username="alex",
        host_key=host_key,
        key_owner="u1",
        allow_private=True,
    )


@pytest.mark.parametrize(
    "pinned,offered,code",
    [
        (False, [b"ssh-rsa", b"ssh-dss"], "unsupported"),
        (True, [b"ssh-rsa"], "unsupported"),
        (True, [b"ssh-ed25519", b"ssh-rsa"], "host_key_mismatch"),
        (False, [b"ssh-rsa", b"rsa-sha2-256"], None),
    ],
    ids=["sha1-only", "pinned-sha1-only", "pinned-type-gone", "shared"],
)
def test_host_key_types_are_read_from_the_kexinits(pinned, offered, code):
    """asyncssh leaves the host key type to the server, and OpenSSH's sshd
    answers a mismatch by dropping the connection without a word."""
    asked = [b"ecdsa-sha2-nistp384"] if pinned else [a.encode() for a in HOST_KEY_ALGS]
    pin = (
        asyncssh.generate_private_key("ecdsa-sha2-nistp384")
        .export_public_key()
        .decode()
        if pinned
        else None
    )

    failure = unmatched(_target(pin), _Handshaken(asked, offered))  # type: ignore[arg-type]

    assert (failure and failure.code) == code
    if code == "unsupported":
        assert "offers no host key type that" in str(failure)


@pytest.mark.parametrize(
    "offered,code,attempts",
    [
        ([b"ssh-rsa"], "unsupported", 1),
        ([b"ssh-ed25519"], "unreachable", 3),
    ],
    ids=["no-host-key-type-in-common", "plain-reset"],
)
def test_a_reset_is_retried_only_when_it_was_not_a_refused_host_key_type(
    monkeypatch, offered, code, attempts
):
    calls: list[str] = []

    async def connect(host, port, *, client_factory, **kwargs):
        calls.append(host)
        asked = [alg.encode() for alg in kwargs["server_host_key_algs"]]
        client_factory().connection_made(_Handshaken(asked, offered))
        raise ConnectionResetError

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    monkeypatch.setattr(_ssh_connect.asyncio, "sleep", no_wait)
    key = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    with pytest.raises(SSHConnectError) as caught:
        asyncio.run(_ssh_connect.connect(_target(), key))

    assert caught.value.code == code
    assert len(calls) == attempts


@pytest.mark.parametrize(
    "exc,code",
    [
        (asyncssh.PermissionDenied("denied"), "auth_failed"),
        (ConnectionRefusedError(), "unreachable"),
        (TimeoutError(), "timeout"),
        (asyncssh.KeyExchangeFailed("Invalid signature"), "unreachable"),
    ],
    ids=["auth", "refused", "timeout", "other-kex-failure"],
)
def test_other_failures_keep_their_codes_and_carry_the_server_version(
    monkeypatch, exc, code
):
    """A refused key says which server refused it, so a pairing can tell an
    sshd too old for the key's line; nothing else changes code."""

    async def connect(host, port, *, client_factory, **kwargs):
        client_factory().connection_made(
            _Handshaken([b"ssh-ed25519"], [b"ssh-ed25519"])
        )
        raise exc

    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    key = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    with pytest.raises(SSHConnectError) as caught:
        asyncio.run(_ssh_connect.connect(_target(), key))

    assert caught.value.code == code
    if code == "auth_failed":
        assert caught.value.server_version == "SSH-2.0-OpenSSH_7.1"
        assert str(caught.value) == (
            "alex@192.168.1.20 did not accept our key. Add the public key to "
            "~/.ssh/authorized_keys for alex on that machine."
        )


def test_the_public_line_of_a_client_key_keeps_its_comment():
    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384", comment="langalpha")

    assert public_key_of(key.export_private_key().decode()) == (
        key.export_public_key().decode().strip()
    )
    assert public_key_of(key.export_private_key().decode()).endswith(" langalpha")
    with pytest.raises(ValueError):
        public_key_of("not a key")


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
async def test_a_modern_server_is_reached():
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        config=None,
    )
    try:
        port = server.sockets[0].getsockname()[1]
        target = SSHTarget(
            host="127.0.0.1",
            port=port,
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        conn = await _ssh_connect.connect(
            target, client_key.export_private_key().decode()
        )
        try:
            assert conn.get_extra_info("send_cipher") in CLIENT_ALGORITHMS["encryption_algs"]
        finally:
            conn.close()
            await conn.wait_closed()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
@pytest.mark.parametrize(
    "server_kex,agreed,level",
    [
        (None, "mlkem1024nistp384-sha384", "info"),
        (
            ["mlkem768x25519-sha256", "curve25519-sha256"],
            "mlkem768x25519-sha256",
            "info",
        ),
        (["ecdh-sha2-nistp384", "curve25519-sha256"], "curve25519-sha256", "warning"),
    ],
    ids=["gateway-like", "openssh-like", "classical"],
)
async def test_each_connect_logs_its_key_exchange(server_kex, agreed, level):
    """asyncssh does not report the key exchange it agreed; it is read from
    the two KEXINITs, and a classical one is a warning naming the server."""
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        server_version="OldSSH_1.0",
        config=None,
        **({"kex_algs": server_kex} if server_kex else {}),
    )
    try:
        target = SSHTarget(
            host="127.0.0.1",
            port=server.sockets[0].getsockname()[1],
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        with capture_logs() as logs:
            conn = await _ssh_connect.connect(
                target, client_key.export_private_key().decode()
            )
        try:
            assert negotiated_kex(conn) == agreed
        finally:
            conn.close()
            await conn.wait_closed()
    finally:
        server.close()
        await server.wait_closed()

    [line] = [entry for entry in logs if "kex" in entry]
    assert line["log_level"] == level
    assert line["kex"] == agreed
    assert line["via"] == "direct"
    assert line["cipher"] == "chacha20-poly1305@openssh.com"
    assert line["server_version"] == "SSH-2.0-OldSSH_1.0"


def test_a_connection_with_no_kexinit_reads_as_unknown():
    class _Bare:
        pass

    assert negotiated_kex(_Bare()) is None  # type: ignore[arg-type]
