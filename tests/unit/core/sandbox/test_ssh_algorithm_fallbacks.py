"""The client keeps every algorithm that is weaker but not broken, after the
stronger ones, and a failed handshake is told by what both sides offered."""

import asyncio

import asyncssh
import pytest
from asyncssh.compression import get_default_compression_algs
from asyncssh.encryption import get_default_encryption_algs
from asyncssh.kex import get_default_kex_algs
from asyncssh.mac import get_default_mac_algs
from asyncssh.packet import Byte, NameList

from harness.core.sandbox.providers import _ssh_connect
from harness.core.sandbox.providers._ssh_algorithms import (
    CLIENT_ALGORITHMS,
    HOST_KEY_ALGS,
    POST_QUANTUM_KEX,
    negotiated_kex,
)
from harness.core.sandbox.providers._ssh_connect import GatewayAccess, SSHTarget
from harness.core.sandbox.providers._ssh_connect_errors import (
    Handshake,
    connect_error,
    unmatched,
)


def _broken(name: str) -> bool:
    return (
        name.endswith("-sha1")
        or name in ("ssh-rsa", "ssh-dss")
        or any(w in name for w in ("cbc", "md5", "arcfour", "3des", "gss"))
    )


@pytest.mark.parametrize(
    "option,defaults",
    [
        ("kex_algs", get_default_kex_algs()),
        ("encryption_algs", get_default_encryption_algs()),
        ("mac_algs", get_default_mac_algs()),
        ("compression_algs", get_default_compression_algs()),
    ],
    ids=["kex", "cipher", "mac", "compression"],
)
def test_every_unbroken_default_is_still_offered(option, defaults):
    """asyncssh's defaults are what the client offered before it named its
    own lists: a server any of them reached still connects."""
    kept = [d.decode() for d in defaults if not _broken(d.decode())]
    # Certificates and security keys sign as the key types behind them.
    kept = [
        d
        for d in kept
        if "-cert-" not in d and not d.startswith(("sk-", "x509v3-", "webauthn"))
    ]

    missing = [d for d in kept if d not in CLIENT_ALGORITHMS[option]]

    assert missing == []


def test_every_host_key_type_asked_for_before_but_sha1_still_is():
    before = (
        "ssh-ed25519",
        "ecdsa-sha2-nistp256",
        "ecdsa-sha2-nistp384",
        "ecdsa-sha2-nistp521",
        "rsa-sha2-512",
        "rsa-sha2-256",
    )

    assert set(before) <= set(HOST_KEY_ALGS)
    assert "ssh-rsa" not in HOST_KEY_ALGS


def test_the_restored_fallbacks_follow_the_stronger():
    kex = CLIENT_ALGORITHMS["kex_algs"]
    ciphers = CLIENT_ALGORITHMS["encryption_algs"]
    macs = CLIENT_ALGORITHMS["mac_algs"]

    classical = [k for k in kex if k not in POST_QUANTUM_KEX]
    assert all(
        kex.index(h) < kex.index(classical[0]) for h in POST_QUANTUM_KEX if h in kex
    )
    assert kex.index("ecdh-sha2-nistp384") < kex.index("ecdh-sha2-nistp256")
    assert kex.index("diffie-hellman-group14-sha256") < kex.index(
        "diffie-hellman-group16-sha512"
    )
    assert max(ciphers.index(c) for c in ciphers if "256" in c or "chacha" in c) < min(
        ciphers.index(c) for c in ciphers if "128" in c or "192" in c
    )
    assert max(macs.index(m) for m in macs if m.startswith("hmac-sha2-")) < macs.index(
        "hmac-sha1"
    )
    assert CLIENT_ALGORITHMS["compression_algs"] == ["none", "zlib@openssh.com"]
    assert "ssh-rsa" not in HOST_KEY_ALGS


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
@pytest.mark.parametrize(
    "server,agreed",
    [
        ({"kex_algs": ["ecdh-sha2-nistp256"]}, "ecdh-sha2-nistp256"),
        (
            {"kex_algs": ["diffie-hellman-group14-sha256"]},
            "diffie-hellman-group14-sha256",
        ),
        (
            {"kex_algs": ["diffie-hellman-group-exchange-sha256"]},
            "diffie-hellman-group-exchange-sha256",
        ),
        ({"encryption_algs": ["aes128-ctr"], "mac_algs": ["hmac-sha1"]}, "aes128-ctr"),
        ({"encryption_algs": ["aes128-gcm@openssh.com"]}, "aes128-gcm@openssh.com"),
    ],
    ids=["p256", "group14", "group-exchange", "aes128-sha1-mac", "aes128-gcm"],
)
async def test_a_server_with_only_a_fallback_connects(server, agreed):
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    listener = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        config=None,
        **server,
    )
    try:
        target = SSHTarget(
            host="127.0.0.1",
            port=listener.sockets[0].getsockname()[1],
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        conn = await _ssh_connect.connect(
            target, client_key.export_private_key().decode()
        )
        try:
            assert agreed in (negotiated_kex(conn), conn.get_extra_info("send_cipher"))
        finally:
            conn.close()
            await conn.wait_closed()
    finally:
        listener.close()
        await listener.wait_closed()


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
@pytest.mark.parametrize("key_type", ["ssh-ed25519", "ecdsa-sha2-nistp384"])
async def test_a_key_of_either_type_minted_so_far_logs_in(key_type):
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key(key_type)
    listener = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        config=None,
    )
    try:
        target = SSHTarget(
            host="127.0.0.1",
            port=listener.sockets[0].getsockname()[1],
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        conn = await _ssh_connect.connect(
            target, client_key.export_private_key().decode()
        )
        conn.close()
        await conn.wait_closed()
    finally:
        listener.close()
        await listener.wait_closed()


def _kexinit(*lists: list[str]) -> bytes:
    """A KEXINIT's message type, cookie and name-lists, the rest left out."""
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


def _theirs(
    kex=("curve25519-sha256",),
    host=("ssh-ed25519",),
    cipher=("aes256-ctr",),
    mac=("hmac-sha2-256",),
) -> bytes:
    return _kexinit(
        list(kex),
        list(host),
        list(cipher),
        list(cipher),
        list(mac),
        list(mac),
        ["none"],
        ["none"],
    )


class _Handshaken:
    """A connection that got as far as both KEXINITs, and maybe the server's
    list of the key types it takes."""

    def __init__(self, server: bytes, version: str, sig_algs: set[bytes] | None = None):
        self._client_kexinit = _ours()
        self._server_kexinit = server
        self._version = version
        if sig_algs is not None:
            self._server_sig_algs = sig_algs

    def get_extra_info(self, name: str, default: object = None) -> object:
        return self._version if name == "server_version" else default


def _target(**fields) -> SSHTarget:
    return SSHTarget(
        **{
            "host": "box",
            "port": 22,
            "username": "alex",
            "host_key": None,
            "key_owner": "u1",
            "allow_private": True,
            **fields,
        }
    )


def _shaken(conn) -> Handshake:
    handshake = Handshake()
    handshake.connection_made(conn)  # type: ignore[arg-type]
    return handshake


def test_a_drop_after_both_kexinits_is_told_as_nothing_in_common():
    """sshd drops the connection as it reads a KEXINIT it shares nothing
    with, and through the gateway that drop reaches asyncssh as a lost
    connection before it reads the server's KEXINIT: the answer is read from
    both, whichever came first."""
    conn = _Handshaken(
        _theirs(kex=("diffie-hellman-group1-sha1",)), "SSH-2.0-OpenSSH_6.6.1p1"
    )

    failure = connect_error(_target(), asyncssh.ConnectionLost("lost"), _shaken(conn))

    assert failure.code == "unsupported"
    assert "offers no key exchange" in str(failure)
    assert "it offers diffie-hellman-group1-sha1" in str(failure)


def test_a_tunneled_dial_dropped_mid_handshake_says_what_was_missing(monkeypatch):
    gateway_key = asyncssh.generate_private_key("ssh-ed25519")
    dialer_key = asyncssh.generate_private_key("ssh-ed25519")

    class _Gateway:
        def is_closed(self) -> bool:
            return False

        def get_extra_info(self, name: str, default: object = None) -> object:
            return default

        def abort(self) -> None:
            pass

    async def connect(host, port, **kwargs):
        if "tunnel" not in kwargs:
            return _Gateway()
        kwargs["client_factory"]().connection_made(
            _Handshaken(
                _theirs(cipher=("aes128-cbc",)), "SSH-2.0-OpenSSH_10.0p2 Debian-7"
            )
        )
        raise asyncssh.ConnectionLost("Connection lost")

    async def loader() -> GatewayAccess:
        return GatewayAccess(
            host="gateway.example",
            port=2222,
            host_key=gateway_key.export_public_key().decode(),
            dialer_key=dialer_key.export_private_key().decode(),
        )

    monkeypatch.setattr(_ssh_connect.asyncssh, "connect", connect)
    monkeypatch.setattr(_ssh_connect, "_gateway_loader", loader)
    key = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    with pytest.raises(_ssh_connect.SSHConnectError) as caught:
        asyncio.run(
            _ssh_connect.connect(
                _target(tunnel="5f0c8a52-3b0e-4d43-9d55-9c3c4f1a2b6e"), key
            )
        )

    assert caught.value.code == "unsupported"
    assert "offers no cipher" in str(caught.value)


def test_no_mac_is_needed_beside_an_authenticating_cipher():
    conn = _Handshaken(
        _theirs(cipher=("chacha20-poly1305@openssh.com",), mac=("hmac-md5",)),
        "SSH-2.0-OpenSSH_10.0p2",
    )

    assert unmatched(_target(), conn) is None  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "version,says,not_says",
    [
        ("SSH-2.0-OpenSSH_10.0p2 Debian-7", "configuration turns off", "too old"),
        ("SSH-2.0-dropbear_2025.89", "configuration turns off", "too old"),
        ("SSH-2.0-OpenSSH_6.6.1p1 Ubuntu-2", "too old", "configuration turns off"),
        ("SSH-2.0-dropbear_2014.63", "too old", "configuration turns off"),
        ("SSH-2.0-SomeSSH_1.0", "Update the machine's SSH server, or allow", "too old"),
    ],
    ids=["new-openssh", "new-dropbear", "old-openssh", "old-dropbear", "unknown"],
)
def test_age_is_blamed_only_on_a_server_that_is_old(version, says, not_says):
    conn = _Handshaken(_theirs(kex=("sntrup761x25519-sha512@openssh.com",)), version)

    failure = unmatched(_target(), conn)  # type: ignore[arg-type]

    assert failure is not None and failure.code == "unsupported"
    assert says in str(failure)
    assert not_says not in str(failure)


@pytest.mark.parametrize(
    "key_type,version,taken,code",
    [
        # sshd hardened the common way: server-sig-algs is its list.
        (
            "ecdsa-sha2-nistp384",
            "SSH-2.0-OpenSSH_10.0p2",
            {b"ssh-ed25519", b"rsa-sha2-512"},
            "key_type_refused",
        ),
        (
            "ssh-ed25519",
            "SSH-2.0-OpenSSH_10.0p2",
            {b"ssh-ed25519", b"rsa-sha2-512"},
            "auth_failed",
        ),
        ("ecdsa-sha2-nistp384", "SSH-2.0-OpenSSH_10.0p2", None, "auth_failed"),
        # Dropbear takes Ed25519 from 2020.79, and says nothing of it.
        ("ssh-ed25519", "SSH-2.0-dropbear_2019.78", None, "key_type_refused"),
        ("ssh-ed25519", "SSH-2.0-dropbear_2022.83", None, "auth_failed"),
    ],
    ids=["hardened-p384", "hardened-ed25519", "unlisted", "old-dropbear", "dropbear"],
)
def test_a_key_refused_for_its_type_says_so(key_type, version, taken, code):
    key = asyncssh.generate_private_key(key_type)
    conn = _Handshaken(_theirs(), version, taken)

    failure = connect_error(
        _target(), asyncssh.PermissionDenied("denied"), _shaken(conn), key
    )

    assert failure.code == code
    assert failure.server_version == version
    if code == "key_type_refused":
        assert key_type in str(failure)
        assert "Add the public key" not in str(failure)


def test_an_old_server_with_only_an_rsa_key_is_told_to_add_a_key_type():
    """OpenSSH before 7.2 signs with an RSA key in SHA-1 alone, and lists the
    type once per key: a newer key type is the fix, short of an update."""
    conn = _Handshaken(_theirs(host=("ssh-rsa", "ssh-rsa")), "SSH-2.0-OpenSSH_6.6.1p1")

    failure = unmatched(_target(), conn)  # type: ignore[arg-type]

    assert failure is not None and failure.code == "unsupported"
    assert "it offers ssh-rsa." in str(failure)
    assert "sign with SHA-1" in str(failure)
    assert "Give its SSH server an Ed25519 or ECDSA host key" in str(failure)
