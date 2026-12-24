"""Why a connect to an SSH machine failed, in a sentence its owner can act on.

A failed handshake is read from what both sides sent rather than from which
side noticed first: an sshd that shares nothing with the client drops the
connection as it reads the client's KEXINIT, and whether asyncssh raises
that as no algorithm in common or as a lost connection depends on whether the
drop reached it before it read the server's KEXINIT, which through the tunnel
gateway it often does not.
"""

from __future__ import annotations

import errno
import re
import socket
from typing import TYPE_CHECKING

import asyncssh
import structlog

from harness.core.sandbox.providers._ssh_algorithms import (
    CLIENT_ALGORITHMS,
    GUARDS,
    HOST_KEY_ALGS,
    logged_names,
    unshared,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.config.product import get_product
from src.utils import refusals

if TYPE_CHECKING:
    from harness.core.sandbox.providers._ssh_connect import SSHTarget

logger = structlog.get_logger(__name__)


def server_version(conn: asyncssh.SSHClientConnection) -> str:
    """The version string the machine's SSH server sent in its handshake."""
    return str(conn.get_extra_info("server_version") or "")


class Handshake(asyncssh.SSHClient):
    """Holds on to the connection, so a connect that fails can still tell
    which SSH server answered and what it offered."""

    def __init__(self) -> None:
        self.conn: asyncssh.SSHClientConnection | None = None

    def connection_made(self, conn: asyncssh.SSHClientConnection) -> None:
        self.conn = conn

    @property
    def server_version(self) -> str:
        return "" if self.conn is None else server_version(self.conn)


def reason(exc: BaseException) -> str:
    """Why a connect failed, in words, not an errno dump."""
    if isinstance(exc, socket.gaierror):
        return "its name did not resolve"
    if isinstance(exc, ConnectionRefusedError):
        return "the connection was refused"
    if isinstance(exc, (ConnectionResetError, asyncssh.ConnectionLost)):
        return "the connection closed before login finished"
    if isinstance(exc, OSError) and exc.errno in (
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
    ):
        return "there is no route to it"
    return str(exc).strip() or type(exc).__name__


# asyncssh's reason when the two sides share no algorithm of one kind.
_NO_MATCH = re.compile(
    r"No matching (key exchange|encryption|MAC|compression) algorithm"
)
_KINDS = {
    "key exchange": "key exchange",
    "encryption": "cipher",
    "MAC": "MAC",
    "compression": "compression",
}
# The server's own name for its software, shown only when it is this plain.
_SOFTWARE = re.compile(r"SSH-2\.0-([A-Za-z0-9._+-]{1,40})")
_OPENSSH = re.compile(r"SSH-2\.0-OpenSSH_(?:for_Windows_)?(\d+)\.(\d+)")
_DROPBEAR = re.compile(r"SSH-2\.0-dropbear_(\d+)\.(\d+)")
# For each kind, one of ours every current OpenSSH has, and the sshd_config
# setting that turns it on.
_ALLOW = {
    "key exchange": ("curve25519-sha256", "KexAlgorithms"),
    "host key type": ("an Ed25519 host key", "HostKey and HostKeyAlgorithms"),
    "cipher": ("aes256-gcm@openssh.com", "Ciphers"),
    "MAC": ("hmac-sha2-256-etm@openssh.com", "MACs"),
    "compression": ("no compression", "Compression"),
}
_SHOWN = 6
# Why a server offering only what the client leaves out is refused, by kind.
_BROKEN_BECAUSE = {
    "key exchange": "any of those: they hash with SHA-1, which is broken",
    "host key type": "any of those: they sign with SHA-1, which is broken",
    "cipher": "any of those: CBC, RC4, 3DES, Blowfish and CAST are no longer safe",
    "MAC": "any of those: MD5 is broken",
    "compression": "any of those",
}
# The client's own list of each kind.
_OURS = {
    "key exchange": CLIENT_ALGORITHMS["kex_algs"],
    "host key type": list(HOST_KEY_ALGS),
    "cipher": CLIENT_ALGORITHMS["encryption_algs"],
    "MAC": CLIENT_ALGORITHMS["mac_algs"],
    "compression": CLIENT_ALGORITHMS["compression_algs"],
}
_LOGGED_VERSION = 80


def _where(target: SSHTarget) -> str:
    where = f"{target.host or 'the machine'} port {target.port}"
    return f"{where} through tunnel {target.tunnel}" if target.tunnel else where


def _log_unshared(
    target: SSHTarget, kind: str, version: str, offered: list[str] | None
) -> None:
    """The connect refused for want of an algorithm of ``kind`` in common."""
    refusals.refused(
        logger,
        GUARDS[kind],
        "SSH connection to %s refused: the server (%r) shares no %s with this "
        "server's allowed list [%s] (CLIENT_ALGORITHMS in "
        "harness/core/sandbox/providers/_ssh_algorithms.py); %s. The machine's "
        "sshd_config setting for it is %s",
        _where(target),
        version[:_LOGGED_VERSION],
        kind,
        ", ".join(_OURS[kind]),
        "the server offered [" + logged_names(offered) + "]"
        if offered is not None
        else "the server's own list was not received",
        _ALLOW[kind][1],
        key=_where(target),
    )


def _is_broken(kind: str, name: str) -> bool:
    """Whether ``name`` is one the client leaves out as broken, rather than
    one it lacks."""
    if kind == "key exchange":
        return name.endswith("-sha1")
    if kind == "host key type":
        return name in ("ssh-rsa", "ssh-dss")
    if kind == "cipher":
        return name.endswith("-cbc") or name.startswith(
            ("arcfour", "3des", "blowfish", "cast128")
        )
    return "md5" in name


def _age(server_version: str) -> bool | None:
    """True for an sshd too old to share an algorithm with the client, False
    for one new enough that only its configuration can have turned them all
    off, None for any other server."""
    found = _OPENSSH.match(server_version)
    if found is not None:
        return (int(found[1]), int(found[2])) < (7, 2)
    found = _DROPBEAR.match(server_version)
    if found is not None:
        return (int(found[1]), int(found[2])) < (2020, 79)
    return None


def nothing_in_common(
    target: SSHTarget, kind: str, server_version: str, offered: list[str]
) -> SSHConnectError:
    """No algorithm of ``kind`` in common, worded for why: what the server
    offers, whether that is only what is broken, and whether it is too old or
    configured to refuse the rest."""
    product = get_product().name
    software = _SOFTWARE.match(server_version)
    named = f" ({software[1]})" if software else ""
    offered = list(dict.fromkeys(offered))
    sentence = (
        f"The SSH server at {target.host or 'the machine'}{named} offers no "
        f"{kind} that {product} accepts"
    )
    if offered:
        more = ", ..." if len(offered) > _SHOWN else ""
        sentence += f"; it offers {', '.join(offered[:_SHOWN])}{more}."
    else:
        sentence += "."
    if offered and all(_is_broken(kind, name) for name in offered):
        sentence += f" {product} no longer accepts {_BROKEN_BECAUSE[kind]}."
    ours, setting = _ALLOW[kind]
    old = _age(server_version)
    if old is True and kind == "host key type":
        sentence += (
            " Give its SSH server an Ed25519 or ECDSA host key, which OpenSSH "
            "has from 6.5 and 5.7 and Dropbear from 2020.79 and 2013.62, or "
            "update it to OpenSSH 7.2 or later, then try again."
        )
    elif old is True:
        sentence += (
            " It is most likely too old: OpenSSH 7.2 or later has what it needs "
            "(5.7 or later, with an Ed25519 or ECDSA host key), as does Dropbear "
            "2020.79 or later. Update the machine's SSH server, then try again."
        )
    elif old is False:
        sentence += (
            " The server is recent enough, so its configuration turns off every "
            f"one {product} takes. Allow {ours} ({setting} in sshd_config, for "
            "OpenSSH), then try again."
        )
    else:
        sentence += (
            f" Update the machine's SSH server, or allow {ours} in its "
            "configuration, then try again."
        )
    return SSHConnectError("unsupported", sentence, server_version=server_version)


def unmatched(
    target: SSHTarget, conn: asyncssh.SSHClientConnection
) -> SSHConnectError | None:
    """What to say when the two KEXINITs share no algorithm of some kind, as
    RFC 4253 picks them: the first of the client's the server lists too.

    None when either KEXINIT is missing, or every kind has one in common. A
    pinned machine whose server no longer offers its pinned key's type, but
    still one worth taking, has had its keys changed rather than grown old.
    """
    found = unshared(conn)
    if found is None:
        return None
    kind, _, offered = found
    version = server_version(conn)
    if (
        kind == "host key type"
        and target.host_key
        and set(offered) & {alg.encode() for alg in HOST_KEY_ALGS}
    ):
        refusals.refused(
            logger,
            "ssh.host_key",
            "SSH connection to %s refused: the server (%r) no longer offers the "
            "type of host key pinned when the computer was added; it offers [%s]. "
            "Reconnect the computer if the machine was reinstalled",
            _where(target),
            version[:_LOGGED_VERSION],
            logged_names([o.decode("ascii", "replace") for o in offered]),
            key=_where(target),
        )
        return SSHConnectError(
            "host_key_mismatch",
            f"{target.host} no longer offers the kind of host key pinned when "
            "this computer was added. If the machine was reinstalled, "
            "reconnect the computer to it.",
            server_version=version,
        )
    names = [o.decode("ascii", "replace") for o in offered]
    _log_unshared(target, kind, version, names)
    return nothing_in_common(target, kind, version, names)


def _key_type_refused(
    target: SSHTarget, conn: asyncssh.SSHClientConnection, key: asyncssh.SSHKey
) -> SSHConnectError | None:
    """A refused key the server's answer says it takes no key of our type for.

    An OpenSSH sshd lists the key types it takes (``server-sig-algs``, from
    ``PubkeyAcceptedAlgorithms``), and Dropbear takes Ed25519 from 2020.79.
    """
    version = server_version(conn)
    key_type = key.get_algorithm()
    taken = {alg for alg in getattr(conn, "_server_sig_algs", set()) if alg}
    if taken and not taken & set(key.sig_algorithms):
        listed = ", ".join(
            sorted(alg.decode("ascii", "replace") for alg in taken)[:_SHOWN]
        )
        refusals.refused(
            logger,
            "ssh.key_type",
            "SSH login to %s refused: the server (%r) takes only keys of the "
            "types [%s] (PubkeyAcceptedAlgorithms in its sshd_config), and this "
            "server's client key is %s",
            _where(target),
            version[:_LOGGED_VERSION],
            logged_names(
                sorted(alg.decode("ascii", "replace") for alg in taken)
            ),
            key_type,
            key=_where(target),
        )
        return SSHConnectError(
            "key_type_refused",
            f"{target.label} did not accept our key: its SSH server takes only "
            f"keys of the types {listed} (PubkeyAcceptedAlgorithms), and ours is "
            f"{key_type}. Add {key_type} to PubkeyAcceptedAlgorithms in its "
            "sshd_config, then try again.",
            server_version=version,
        )
    dropbear = _DROPBEAR.match(version)
    if (
        dropbear is not None
        and key_type == "ssh-ed25519"
        and (int(dropbear[1]), int(dropbear[2])) < (2020, 79)
    ):
        refusals.refused(
            logger,
            "ssh.key_type",
            "SSH login to %s refused: the server is Dropbear %s.%s, which takes "
            "%s keys only from 2020.79, and this server's client key is %s",
            _where(target),
            dropbear[1],
            dropbear[2],
            key_type,
            key_type,
            key=_where(target),
        )
        return SSHConnectError(
            "key_type_refused",
            f"{target.label} did not accept our key: its SSH server is Dropbear "
            f"{dropbear[1]}.{dropbear[2]}, and our key is {key_type}, which "
            "Dropbear takes from 2020.79. Update Dropbear, then try again.",
            server_version=version,
        )
    return None


def connect_error(
    target: SSHTarget,
    exc: BaseException,
    handshake: Handshake,
    key: asyncssh.SSHKey | None = None,
) -> SSHConnectError:
    """The failure of one connect to *target*, ``key`` the client key it
    offered."""
    where = f"{target.host} on port {target.port}"
    version = handshake.server_version
    conn = handshake.conn
    if isinstance(exc, asyncssh.PermissionDenied):
        refused = (
            None
            if conn is None or key is None
            else _key_type_refused(target, conn, key)
        )
        return refused or SSHConnectError(
            "auth_failed",
            f"{target.label} did not accept our key. Add the public key to "
            f"~/.ssh/authorized_keys for {target.username} on that machine.",
            server_version=version,
        )
    if isinstance(exc, asyncssh.HostKeyNotVerifiable):
        refusals.refused(
            logger,
            "ssh.host_key",
            "SSH connection to %s refused: the server (%r) presented a host key "
            "that does not match the one pinned when the computer was added. "
            "Reconnect the computer if the machine was reinstalled",
            _where(target),
            version[:_LOGGED_VERSION],
            key=_where(target),
        )
        return SSHConnectError(
            "host_key_mismatch",
            f"{target.host} presented a different host key from the one pinned "
            "when this computer was added. If the machine was reinstalled, "
            "reconnect the computer to it.",
        )
    if conn is not None:
        found = unmatched(target, conn)
        if found is not None:
            return found
    if isinstance(exc, asyncssh.KeyExchangeFailed) and (
        found_kind := _NO_MATCH.match(exc.reason)
    ):
        _log_unshared(target, _KINDS[found_kind[1]], version, None)
        return nothing_in_common(target, _KINDS[found_kind[1]], version, [])
    if isinstance(exc, TimeoutError):
        return SSHConnectError(
            "timeout",
            f"{where} did not answer within {int(target.connect_timeout)} seconds.",
        )
    return SSHConnectError("unreachable", f"Could not reach {where}: {reason(exc)}.")
