"""Which requests an open-source server takes for its owner.

With no sign-in, an open-source server takes a request that presents nothing
for its one user. The desktop app's server also runs code on its own machine,
where any container reaches it as ``host.docker.internal`` and can name any
Host, and Docker Desktop shows that connection as one from 127.0.0.1, so
nothing about a request tells a container from the app. So the app gives the
server a secret at each launch (``LANGALPHA_OWNER_SECRET``) and adds it to its
own windows' requests, and with one set only a request carrying it is the
owner. The server's calls to itself carry its service token and a computer's
calls its own token, as on a hosted server, which has no owner fallback.

Where computers are given a host of their own to reach this server at
(``SERVER_SANDBOX_URL``, apart from the app's hosts), a request naming that host
is never the owner, secret or not: everything a computer calls there proves
itself with a token of its own. This holds where the network makes that host
the only way computers reach this server (a public sandbox host before a
private app); Docker computers on this machine can name any host instead.
"""

from __future__ import annotations

import hmac
import logging
import os
from collections.abc import Mapping
from typing import Any

from fastapi import HTTPException

from src.config.product import get_product
from src.config.urls import hostname_of, is_loopback_name
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

OWNER_SECRET_ENV = "LANGALPHA_OWNER_SECRET"
OWNER_HEADER = "x-langalpha-owner"


def _sandbox_only_host() -> str | None:
    """The host computers are given to reach this server at, when it is none
    of the app's and no loopback name; None otherwise."""
    from src.config import env

    if env.URL_SOURCES.get("SERVER_SANDBOX_URL", ("unset", ""))[0] != "set":
        return None
    host = hostname_of(env.SERVER_SANDBOX_URL)
    if not host or is_loopback_name(host):
        return None
    if host in {hostname_of(env.SERVER_BASE_URL), hostname_of(env.PUBLIC_APP_URL)}:
        return None
    return host


def _names_sandbox_host(scope: Mapping[str, Any]) -> bool:
    host = _sandbox_only_host()
    if host is None:
        return False
    for name, value in scope.get("headers") or ():
        if name == b"host":
            return hostname_of(value.decode("latin-1")) == host
    return False


def is_owner(scope: Mapping[str, Any]) -> bool:
    """Whether the owner fallback may answer *scope*: any request where no
    secret is set, as on a server the app did not start, but one naming the
    computers' own host. A server the app started without one answers no one,
    rather than everyone."""
    if _names_sandbox_host(scope):
        return False
    secret = os.environ.get(OWNER_SECRET_ENV, "")
    if not secret:
        return os.environ.get("LANGALPHA_DESKTOP_APP") != "1"
    for name, value in scope.get("headers") or ():
        if name == OWNER_HEADER.encode():
            return hmac.compare_digest(value, secret.encode())
    return False


def refusal() -> str:
    """What a request the owner fallback will not answer is told."""
    return f"This server takes a request with no token only from the {get_product().name} app."


def note_refusal(scope: Mapping[str, Any]) -> None:
    """Log a refusal the computers' own host decided; any other is the app's
    secret missing, which is ordinary traffic."""
    if not _names_sandbox_host(scope):
        return
    host = _sandbox_only_host()
    route = getattr(scope.get("route"), "path", None) or scope.get("type", "request")
    refused(
        logger,
        "owner.sandbox_host",
        "Refused a request with no token sent to the computers' host %s (SERVER_SANDBOX_URL) "
        "for %s: the owner fallback never answers there, so a caller must carry a token",
        host,
        route,
        key=host,
    )


def refuse_unless_owner(scope: Mapping[str, Any]) -> None:
    """Raise 401 where the open-source owner fallback would answer anyone else."""
    if not is_owner(scope):
        note_refusal(scope)
        raise HTTPException(status_code=401, detail=refusal())
