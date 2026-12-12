"""What the server's SSH connections negotiate, and reading back what they agreed.

The client lists here are what every connection the server makes offers; the
tunnel gateway's server keeps lists of its own (``src/server/ssh_gateway``),
filtered the same way, and both sides log what a connection agreed through
:func:`negotiated`.
"""

from __future__ import annotations

from typing import Any, Literal, NamedTuple

import asyncssh
from asyncssh.compression import get_compression_algs
from asyncssh.encryption import get_encryption_algs
from asyncssh.kex import get_kex_algs
from asyncssh.mac import get_mac_algs
from asyncssh.packet import PacketDecodeError, SSHPacket
from asyncssh.public_key import get_public_key_algs

# The key exchanges that hold against a quantum computer: each pairs a
# post-quantum KEM (ML-KEM, FIPS 203, or Streamlined NTRU Prime) with a
# classical curve, so it is no weaker than the curve alone.
POST_QUANTUM_KEX = frozenset(
    {
        "mlkem1024nistp384-sha384",
        "mlkem768x25519-sha256",
        "mlkem768nistp256-sha256",
        "sntrup761x25519-sha512",
        "sntrup761x25519-sha512@openssh.com",
    }
)

# What every connection offers, the gateway's included. Each list leads with
# the strongest and keeps, after it, every algorithm that is weaker but not
# broken, so a server that has nothing better still connects: the KEXINITs
# both sides send are in the exchange hash, so no one in between can make a
# connection settle for a later name than both ends share. Left out is what
# is broken: SHA-1 key exchanges and signatures (``ssh-rsa``), CBC, RC4 and
# 3DES ciphers, and MD5. HMAC-SHA1 is not a SHA-1 signature: its strength
# does not rest on collisions.
#
# Post-quantum hybrids lead the key exchanges: ML-KEM-1024 with P-384 (CNSA
# 2.0's KEM) first, which neither OpenSSH nor the helper has, so it is the
# workers' hop to the gateway that gets it, then OpenSSH's hybrids. Every
# classical exchange is as exposed as the next to a quantum computer, so they
# follow in asyncssh's own order, as before the hybrids, but for group
# exchange, which comes last: asyncssh takes a group as small as 1024 bits
# from it, where the fixed groups are 2048 bits or more. Each list keeps only
# what this asyncssh can do, in this order: the hybrids and UMAC need crypto
# libraries it may lack, and Streamlined NTRU Prime needs liboqs, which the
# backend image does not ship, so OpenSSH 9.0 to 9.8 agrees on X25519 with it.
_KEX_ALGS = (
    "mlkem1024nistp384-sha384",
    "mlkem768x25519-sha256",
    "mlkem768nistp256-sha256",
    "sntrup761x25519-sha512",
    "sntrup761x25519-sha512@openssh.com",
    "curve25519-sha256",
    "curve25519-sha256@libssh.org",
    "curve448-sha512",
    "ecdh-sha2-nistp521",
    "ecdh-sha2-nistp384",
    "ecdh-sha2-nistp256",
    "ecdh-sha2-1.3.132.0.10",
    "diffie-hellman-group14-sha256",
    "diffie-hellman-group15-sha512",
    "diffie-hellman-group16-sha512",
    "diffie-hellman-group17-sha512",
    "diffie-hellman-group18-sha512",
    "diffie-hellman-group14-sha256@ssh.com",
    "rsa2048-sha256",
    "diffie-hellman-group-exchange-sha256",
)
# AES-256 and ChaCha20 first, whose 256-bit keys hold against Grover's search
# too; AES-128 for a server with nothing else.
_ENCRYPTION_ALGS = (
    "chacha20-poly1305@openssh.com",
    "aes256-gcm@openssh.com",
    "aes256-ctr",
    "aes128-gcm@openssh.com",
    "aes192-ctr",
    "aes128-ctr",
)
_MAC_ALGS = (
    "hmac-sha2-512-etm@openssh.com",
    "hmac-sha2-256-etm@openssh.com",
    "umac-128-etm@openssh.com",
    "hmac-sha2-512",
    "hmac-sha2-256",
    "umac-128@openssh.com",
    "umac-64-etm@openssh.com",
    "hmac-sha1-etm@openssh.com",
    "umac-64@openssh.com",
    "hmac-sha1",
    "hmac-sha256-2@ssh.com",
    "hmac-sha224@ssh.com",
    "hmac-sha256@ssh.com",
    "hmac-sha384@ssh.com",
    "hmac-sha512@ssh.com",
)
# Only after logging in (OpenSSH's delayed compression), and only with a
# server that will not go without it.
_COMPRESSION_ALGS = ("none", "zlib@openssh.com")
# The keys a machine may prove itself with, and the client key's signatures:
# on first contact the key a machine is asked for is the one that gets
# pinned, so a machine that has a P-384 or P-521 key is pinned by it, and
# otherwise by Ed25519, as OpenSSH would choose, rather than by RSA, which
# asyncssh's own order leads with. RSA keys sign with SHA-2 (OpenSSH 7.2 and
# later); ``ssh-rsa`` is SHA-1.
_KEY_ALGS = (
    "ecdsa-sha2-nistp384",
    "ecdsa-sha2-nistp521",
    "ssh-ed25519",
    "ecdsa-sha2-nistp256",
    "rsa-sha2-512",
    "rsa-sha2-256",
)


def offered(wanted: tuple[str, ...], available: list[bytes]) -> list[str]:
    """*wanted* in its order, less what this asyncssh does not offer."""
    return [alg for alg in wanted if alg.encode() in available]


# The client's options for ``asyncssh.connect``.
CLIENT_ALGORITHMS: dict[str, Any] = {
    "kex_algs": offered(_KEX_ALGS, get_kex_algs()),
    "encryption_algs": offered(_ENCRYPTION_ALGS, get_encryption_algs()),
    "mac_algs": offered(_MAC_ALGS, get_mac_algs()),
    "compression_algs": offered(_COMPRESSION_ALGS, get_compression_algs()),
    "signature_algs": offered(_KEY_ALGS, get_public_key_algs()),
    "gss_kex": False,
}
HOST_KEY_ALGS = tuple(offered(_KEY_ALGS, get_public_key_algs()))


def namelist(kexinit: bytes, index: int) -> list[bytes]:
    """Name-list ``index`` of a KEXINIT as asyncssh keeps it, [] when it does
    not parse."""
    # The message type and a 16-byte cookie, then the name-lists in order:
    # key exchanges, host key types, ciphers, MACs, compression.
    try:
        packet = SSHPacket(kexinit[17:])
        for _ in range(index):
            packet.get_namelist()
        return packet.get_namelist()
    except PacketDecodeError:
        return []


def _kex_names(kexinit: bytes) -> list[str]:
    # Less the extension flags, which name no key exchange.
    return [
        name.decode("ascii", "replace")
        for name in namelist(kexinit, 0)
        if not name.startswith((b"ext-info-", b"kex-strict-"))
    ]


def negotiated_kex(
    conn: asyncssh.SSHClientConnection | asyncssh.SSHServerConnection,
) -> str | None:
    """The key exchange *conn* agreed on, None when it cannot be read.

    asyncssh reports the cipher and MAC agreed (``get_extra_info``) but not
    the key exchange. It keeps both sides' KEXINIT for the exchange hash, so
    the choice is worked out from them as RFC 4253 makes it: the first of the
    client's that the server lists too.
    """
    client = _kex_names(getattr(conn, "_client_kexinit", b""))
    server = set(_kex_names(getattr(conn, "_server_kexinit", b"")))
    return next((alg for alg in client if alg in server), None)


# A peer's version string is its own to write; it is logged cut to this.
_LOGGED_VERSION_MAX = 80


class Negotiated(NamedTuple):
    kex: str | None
    cipher: object
    peer_version: str  # cut for a log line
    post_quantum: bool


def negotiated(
    conn: asyncssh.SSHClientConnection | asyncssh.SSHServerConnection,
    *,
    peer: Literal["server", "client"],
) -> Negotiated:
    """How *conn* is protected, for its one log line: ``peer`` is the other
    end, ``server`` on the client's side of a connection."""
    kex = negotiated_kex(conn)
    return Negotiated(
        kex=kex,
        # The cipher of what the client sends.
        cipher=conn.get_extra_info(
            "send_cipher" if peer == "server" else "recv_cipher"
        ),
        peer_version=str(conn.get_extra_info(f"{peer}_version") or "")[
            :_LOGGED_VERSION_MAX
        ],
        post_quantum=kex in POST_QUANTUM_KEX,
    )


# What each of a KEXINIT's name-lists settles, in their order (RFC 4253 7.1):
# key exchanges, host key types, then a cipher, a MAC and a compression each
# way, client to server first.
_LISTS = (
    "key exchange",
    "host key type",
    "cipher",
    "cipher",
    "MAC",
    "MAC",
    "compression",
    "compression",
)
# A cipher that authenticates what it encrypts, so no MAC is agreed beside it.
_AEAD = (
    b"chacha20-poly1305@openssh.com",
    b"aes128-gcm@openssh.com",
    b"aes256-gcm@openssh.com",
)
# Not algorithms: the extensions a KEXINIT announces among its key exchanges.
_MARKERS = (b"ext-info-", b"kex-strict-", b"kexguess2@")
# The guard a refusal for want of each kind in common is logged under.
GUARDS = {
    "key exchange": "ssh.kex",
    "host key type": "ssh.host_key_algorithm",
    "cipher": "ssh.cipher",
    "MAC": "ssh.mac",
    "compression": "ssh.compression",
}
_LOGGED_NAMES = 24


def logged_names(names: list[str]) -> str:
    """A peer's algorithm names for a log line: printable, and only so many."""
    shown = [
        "".join(c if c.isprintable() else "?" for c in name[:64])
        for name in names[:_LOGGED_NAMES]
    ]
    more = ", ..." if len(names) > _LOGGED_NAMES else ""
    return ", ".join(shown) + more


def _first_shared(asked: list[bytes], offered: list[bytes]) -> bytes | None:
    return next((alg for alg in asked if alg in offered), None)


def unshared(
    conn: asyncssh.SSHClientConnection | asyncssh.SSHServerConnection,
) -> tuple[str, list[bytes], list[bytes]] | None:
    """The first kind of algorithm the two KEXINITs on ``conn`` share none of,
    with the client's list of it and the server's; None when either KEXINIT is
    missing or every kind has one in common."""
    client = getattr(conn, "_client_kexinit", b"")
    server = getattr(conn, "_server_kexinit", b"")
    if not client or not server:
        return None
    chosen: dict[int, bytes | None] = {}
    for index, kind in enumerate(_LISTS):
        asked = namelist(client, index)
        offered = namelist(server, index)
        if index == 0:
            asked = [a for a in asked if not a.startswith(_MARKERS)]
            offered = [o for o in offered if not o.startswith(_MARKERS)]
        if kind == "MAC" and chosen.get(index - 2) in _AEAD:
            continue
        if not asked or not offered:
            return None
        chosen[index] = _first_shared(asked, offered)
        if chosen[index] is None:
            return kind, asked, offered
    return None
