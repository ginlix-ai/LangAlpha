"""What the gateway's SSH server negotiates, and the line each login logs on it."""

from __future__ import annotations

import logging

import asyncssh
from asyncssh.kex import get_kex_algs

from harness.core.sandbox.providers._ssh_algorithms import (
    GUARDS,
    logged_names,
    negotiated,
    offered,
    unshared,
)
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

# What a connection may negotiate. asyncssh's defaults also offer an RSA key
# exchange, which makes a new RSA key per connection, and Diffie-Hellman
# groups up to 8192 bits: tens of milliseconds of the gateway's one loop each,
# and any client may ask for them before logging in. These cost well under
# one, and OpenSSH has offered them since 6.5. No compression.
#
# Post-quantum hybrids first: ML-KEM-1024 with P-384 for the workers, whose
# client leads with it, ML-KEM-768 with X25519 for OpenSSH 9.9 and later and
# the helper, and Streamlined NTRU Prime, which this asyncssh has only with
# liboqs, which the backend image does not ship: OpenSSH 9.0 to 9.8 agrees on
# X25519 here. The curves are for every OpenSSH without ML-KEM, X25519 first
# as OpenSSH prefers it, and the pairing script asks a machine's ssh for what
# this gateway offers, in this order.
KEX_ALGS = (
    "mlkem1024nistp384-sha384",
    "mlkem768x25519-sha256",
    "sntrup761x25519-sha512",
    "sntrup761x25519-sha512@openssh.com",
    "curve25519-sha256",
    "curve25519-sha256@libssh.org",
    "ecdh-sha2-nistp384",
    "ecdh-sha2-nistp256",
)
# AES-256 and ChaCha20 first; AES-128 for a client with nothing else.
ENCRYPTION_ALGS = (
    "chacha20-poly1305@openssh.com",
    "aes256-gcm@openssh.com",
    "aes128-gcm@openssh.com",
    "aes256-ctr",
    "aes128-ctr",
)
MAC_ALGS = ("hmac-sha2-256-etm@openssh.com", "hmac-sha2-512-etm@openssh.com")


def kex_algs() -> list[str]:
    """The key exchanges above this asyncssh can do.

    The hybrids need crypto libraries asyncssh may lack. Without ML-KEM the
    gateway does not listen at all, rather than serve the internet on curves
    alone because a build lost it.

    Raises:
        RuntimeError: This asyncssh has no ML-KEM key exchange.
    """
    algs = offered(KEX_ALGS, get_kex_algs())
    if not any(alg.startswith("mlkem") for alg in algs):
        raise RuntimeError(
            "asyncssh offers no ML-KEM key exchange here, and the tunnel "
            "gateway does not listen without one. It needs pyca/cryptography "
            "built with OpenSSL 3.5 or later (its wheels are), AWS-LC or "
            "BoringSSL, or else liboqs installed."
        )
    return algs


def log_login(conn: asyncssh.SSHServerConnection, who: str) -> None:
    """How a login's connection is protected, logged once it logged in, so a
    stranger's handshakes add no line each. A warning when its key exchange
    is not post-quantum, since what it carries can be recorded now and
    decrypted later; the client's version says which OpenSSH needs updating
    (9.9 or later has ML-KEM)."""
    found = negotiated(conn, peer="client")
    if found.post_quantum:
        logger.info(
            "%s logged in: key exchange %s, cipher %s, client %r",
            who,
            found.kex,
            found.cipher,
            found.peer_version,
        )
    else:
        logger.warning(
            "%s logged in without a post-quantum key exchange: key exchange "
            "%s, cipher %s, client %r",
            who,
            found.kex or "unknown",
            found.cipher,
            found.peer_version,
        )


def log_unshared(conn: asyncssh.SSHServerConnection, peer: tuple | None) -> None:
    """A connection that closed in its handshake, when that was for want of an
    algorithm in common with the gateway: what the client offered, and what
    the gateway allows. ``peer`` is the connection's peername, read while it
    was open."""
    found = unshared(conn)
    if found is None:
        return
    kind, theirs, ours = found
    host = str(peer[0]).partition("%")[0] if peer else "unknown"
    refused(
        logger,
        GUARDS[kind].replace("ssh.", "ssh_gateway.", 1),
        "Tunnel gateway refused a connection from %s: it shares no %s with the "
        "gateway, which allows [%s] (src/server/ssh_gateway/algorithms.py); "
        "the client %r offered [%s]",
        host,
        kind,
        ", ".join(o.decode("ascii", "replace") for o in ours),
        str(conn.get_extra_info("client_version") or "")[:80],
        logged_names([t.decode("ascii", "replace") for t in theirs]),
        key=host,
    )
