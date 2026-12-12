"""The one place a Postgres connection is built from the ``DB_*`` settings.

Every reader of the database (the app-data and checkpointer pools, the
metrics callbacks, the migration chains, the operator scripts, a pack's own
command) builds its target here, so the TLS settings mean the same thing on
every connection.

TLS is one policy for the server, read unprefixed whatever pool asks:

- ``DB_SSLMODE``: libpq's ``sslmode``. Unset or blank is ``prefer``, which
  falls back to plaintext when the server offers no TLS and never checks the
  certificate; ``verify-full`` is the mode that authenticates the server.
- ``DB_SSLROOTCERT``: libpq's ``sslrootcert``, the path to a PEM bundle of the
  certificate authorities the server's certificate must chain to, or
  ``system`` for the operating system's CA bundle, or certifi's when the
  image has none (libpq 16 or later, which then takes ``verify-full`` and
  nothing weaker). ``system`` is resolved here to the path of that bundle,
  because the libpq inside the psycopg wheel has no certificate directory of
  its own to read. Set with ``DB_SSLMODE`` unset, the mode is ``verify-full``.

Standard library only, and nothing imported from ``src`` but the log helper
where it can be: the migration chains load this file by its path, and the
operator scripts import it without ``src.config``, whose import loads the
repository's ``.env``.
"""

from __future__ import annotations

import logging
import os
import ssl
from collections.abc import Iterable, Mapping
from typing import Any, NamedTuple
from urllib.parse import quote

try:
    from src.utils.refusals import refused
except ImportError:  # loaded by its path, where src is not importable

    def refused(
        logger: logging.Logger,
        guard: str,
        message: str,
        *args: object,
        key: object | None = None,
        level: int = logging.WARNING,
    ) -> None:
        logger.log(level, f"[guard:{guard}] {message}", *args)


logger = logging.getLogger(__name__)

__all__ = [
    "DEFAULT_SSLMODE",
    "SSLMODES",
    "SYSTEM_ROOTCERT",
    "PostgresTarget",
    "connection_kwargs",
    "connection_url",
    "postgres_target",
    "tls_fell_back_to_plaintext",
    "resolve_system_rootcert",
    "tls_settings",
    "tls_shortfall",
]

#: libpq's modes, weakest first.
SSLMODES: tuple[str, ...] = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
DEFAULT_SSLMODE = "prefer"
#: The ``sslrootcert`` value that names the operating system's store.
SYSTEM_ROOTCERT = "system"


#: Where Linux distributions keep the CA bundle, after what OpenSSL reports.
_OS_BUNDLES = (
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
)


def _certifi_bundle() -> str | None:
    try:
        import certifi
    except Exception:  # certifi is optional here
        return None
    return certifi.where()


def _default_bundles() -> list[str]:
    candidates = [ssl.get_default_verify_paths().openssl_cafile, *_OS_BUNDLES, _certifi_bundle()]
    return [c for c in candidates if c]


def resolve_system_rootcert(
    environ: Mapping[str, str] | None = None, candidates: Iterable[str] | None = None
) -> str:
    """The CA bundle ``DB_SSLROOTCERT=system`` stands for, as a file path.

    libpq's own ``system`` reads the certificate directory its bundled OpenSSL
    was built with, which does not exist where the wheel runs, so the bundle is
    named explicitly. The first that is a file wins: ``SSL_CERT_FILE`` when
    the operator set it, then ``candidates`` (default: the operating system's
    bundle, then certifi's). The server sets ``SSL_CERT_FILE`` to certifi's
    bundle when nothing else did; that default does not count as the
    operator's, so every process resolves ``system`` to the same file. With
    none, ``system`` is returned unchanged and libpq reports the failure.
    """
    env = os.environ if environ is None else environ
    bundles = list(_default_bundles() if candidates is None else candidates)
    named = env.get("SSL_CERT_FILE")
    chosen = [None if named == _certifi_bundle() else named, *bundles]
    for path in chosen:
        if path and os.path.isfile(path):
            return path
    refused(
        logger,
        "tls.postgres_rootcert",
        "DB_SSLROOTCERT=system names no CA bundle on this machine (SSL_CERT_FILE, the "
        "operating system's or certifi's), so Postgres connections will fail certificate "
        "checks: set DB_SSLROOTCERT to a CA bundle's path",
        level=logging.ERROR,
    )
    return SYSTEM_ROOTCERT


class PostgresTarget(NamedTuple):
    host: str
    port: str
    dbname: str
    user: str
    password: str
    sslmode: str
    #: A path, ``system`` (when no bundle was found), or None for libpq's own default.
    sslrootcert: str | None


def tls_settings(environ: Mapping[str, str] | None = None) -> tuple[str, str | None]:
    """``(sslmode, sslrootcert)`` from ``DB_SSLMODE`` and ``DB_SSLROOTCERT``.

    Raises ValueError on a mode libpq does not know, and on ``system`` with a
    mode weaker than ``verify-full``, which libpq would refuse at the first
    connection rather than at start-up.
    """
    env = os.environ if environ is None else environ
    rootcert = (env.get("DB_SSLROOTCERT") or "").strip() or None
    raw = (env.get("DB_SSLMODE") or "").strip()
    if not raw:
        return ("verify-full" if rootcert else DEFAULT_SSLMODE), rootcert
    mode = raw.lower()
    if mode not in SSLMODES:
        raise ValueError(f"DB_SSLMODE={raw!r} is not a libpq sslmode: use one of {', '.join(SSLMODES)}")
    if rootcert == SYSTEM_ROOTCERT and mode != "verify-full":
        raise ValueError(
            f"DB_SSLROOTCERT=system takes DB_SSLMODE=verify-full, not {mode}: "
            "set verify-full, or leave DB_SSLMODE unset"
        )
    return mode, rootcert


def postgres_target(
    prefix: str = "DB_",
    *,
    environ: Mapping[str, str] | None = None,
    host: str | None = None,
    port: str | int | None = None,
    dbname: str | None = None,
    user: str | None = None,
    password: str | None = None,
) -> PostgresTarget:
    """The database ``<prefix>HOST``/``PORT``/``NAME``/``USER``/``PASSWORD``
    name, with the server's TLS settings.

    ``prefix`` picks the pool: ``DB_`` for the app data, ``MEMORY_DB_`` for
    the checkpointer. A keyword given and non-empty wins over its variable.
    """
    env = os.environ if environ is None else environ
    sslmode, sslrootcert = tls_settings(env)
    if sslrootcert == SYSTEM_ROOTCERT:
        sslrootcert = resolve_system_rootcert(env)
    return PostgresTarget(
        host=host or env.get(f"{prefix}HOST", "localhost"),
        port=str(port or env.get(f"{prefix}PORT", "5432")),
        dbname=dbname or env.get(f"{prefix}NAME", "postgres"),
        user=user or env.get(f"{prefix}USER", "postgres"),
        password=password or env.get(f"{prefix}PASSWORD", "postgres"),
        sslmode=sslmode,
        sslrootcert=sslrootcert,
    )


def connection_url(target: PostgresTarget, scheme: str = "postgresql") -> str:
    """``target`` as a URL libpq reads, and SQLAlchemy too with
    ``scheme="postgresql+psycopg"``.

    The user and password are percent-encoded whole (never ``+`` for a space,
    which libpq keeps as a plus), as is every query value. A socket directory
    host travels in the query, where both readers take it; an IPv6 address is
    bracketed. The database name is written as given: SQLAlchemy does not
    decode it.
    """
    query = []
    host, port = target.host, target.port
    if host.startswith("/"):
        query += [("host", host), ("port", port)]
        authority = ""
    else:
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        authority = f"{host}:{port}"
    query.append(("sslmode", target.sslmode))
    if target.sslrootcert:
        query.append(("sslrootcert", target.sslrootcert))
    return (
        f"{scheme}://{quote(target.user, safe='')}:{quote(target.password, safe='')}"
        f"@{authority}/{target.dbname}?"
        + "&".join(f"{key}={quote(value, safe='/')}" for key, value in query)
    )


def connection_kwargs(target: PostgresTarget) -> dict[str, str]:
    """``target`` as keyword arguments for ``psycopg.connect`` or
    ``make_conninfo``, which need no encoding."""
    kwargs = {
        "host": target.host.strip("[]") if target.host.startswith("[") else target.host,
        "port": target.port,
        "dbname": target.dbname,
        "user": target.user,
        "password": target.password,
        "sslmode": target.sslmode,
    }
    if target.sslrootcert:
        kwargs["sslrootcert"] = target.sslrootcert
    return kwargs


def tls_fell_back_to_plaintext(conn: Any, environ: Mapping[str, str] | None = None) -> bool:
    """Whether ``conn``, a psycopg connection, runs unencrypted because
    ``DB_SSLMODE`` let it fall back (``prefer`` or ``allow``) rather than
    because it asked for plaintext."""
    return tls_settings(environ)[0] in ("allow", "prefer") and not conn.pgconn.ssl_in_use


def tls_shortfall(sslmode: str, sslrootcert: str | None = None) -> str | None:
    """What a connection under ``sslmode`` leaves open, or None for
    ``verify-full``, the one mode that both encrypts and authenticates the
    server."""
    if sslmode == "verify-full":
        return None
    if sslmode in ("disable", "allow", "prefer"):
        return "it may run unencrypted, and the server's certificate is never checked"
    if sslmode == "require" and not sslrootcert:
        return "it is encrypted, but the server's certificate is never checked"
    return "the server's certificate is checked against its CA, but not its host name"
