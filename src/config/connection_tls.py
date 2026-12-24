"""Start-up warnings for a multi-user server whose connections to Postgres or
Redis do not authenticate the other end.

Both connections carry what one user must never see of another: the Postgres
one carries the encryption key and decrypted secrets as query parameters, the
Redis one every live turn's stream. A self-hosted server (``HOST_MODE=oss``)
is not warned: a local Postgres or Redis without TLS is the norm there.

Warnings rather than refusals, since a server on a private network may
accept the risk; each names the setting that closes it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from urllib.parse import parse_qs, unquote, urlsplit

from src.config import settings
from src.utils.postgres_conninfo import tls_settings, tls_shortfall
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

__all__ = ["check_at_boot", "postgres_tls_warning", "redis_tls_warning"]


def postgres_tls_warning(environ: Mapping[str, str] | None = None) -> str | None:
    """The warning for ``DB_SSLMODE`` short of ``verify-full`` on a multi-user
    server, or None."""
    if not settings.multi_user():
        return None
    sslmode, sslrootcert = tls_settings(environ)
    shortfall = tls_shortfall(sslmode, sslrootcert)
    if shortfall is None:
        return None
    return (
        f"DB_SSLMODE={sslmode}: {shortfall}, on the connection that carries the "
        "encryption key and users' decrypted secrets. Set DB_SSLMODE=verify-full "
        "and DB_SSLROOTCERT to the CA bundle of the database's certificate "
        "(or DB_SSLROOTCERT=system for the OS CA bundle, or certifi's when the image has none)."
    )


def _is_local(url: str) -> bool:
    """Whether ``url`` reaches Redis on this machine: a unix socket, or a
    loopback host."""
    from src.config.urls import host_class

    if urlsplit(url).scheme == "unix":
        return True
    return host_class(url) == "loopback"


def redis_tls_warning(url: str) -> str | None:
    """The warning for a multi-user server's Redis reached beyond this
    machine without verified TLS, or None. Never repeats the URL, which can
    carry the password."""
    if not settings.multi_user() or not url:
        return None
    try:
        parts = urlsplit(url)
    except ValueError:
        # redis-py cannot read it either, and the cache's own start-up reports that.
        return None
    if _is_local(url):
        return None
    if parts.scheme != "rediss":
        return (
            "REDIS_URL reaches a Redis beyond this machine over plaintext (redis://). "
            "Use rediss:// (TLS, the server's certificate verified against the system "
            "store, or the CA bundle given as ?ssl_ca_certs=/path/ca.pem)."
        )
    # Read as redis-py reads it: the first value of a repeated option,
    # percent-decoded once more after parse_qs.
    query = {key: unquote(values[0]).strip().lower() for key, values in parse_qs(parts.query).items()}
    if query.get("ssl_cert_reqs") in ("none", "optional") or query.get("ssl_check_hostname") in (
        "false", "0", "no", "n", "f",
    ):
        return (
            "REDIS_URL turns off part of rediss:// certificate verification "
            "(ssl_cert_reqs or ssl_check_hostname). Remove it, and give the CA bundle "
            "as ?ssl_ca_certs=/path/ca.pem if the certificate is from a private CA."
        )
    return None


def check_at_boot(redis_url: str | None) -> None:
    """Log each warning once; ``redis_url`` is the URL the cache connects to,
    or None when the cache is off."""
    if warning := postgres_tls_warning():
        refused(logger, "tls.postgres", "%s", warning)
    if redis_url and (warning := redis_tls_warning(redis_url)):
        refused(logger, "tls.redis", "%s", warning)
