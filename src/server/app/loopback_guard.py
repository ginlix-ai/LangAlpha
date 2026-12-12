"""Keeps web pages away from an open-source server.

An open-source server has no sign-in: a request that reaches it acts as its
owner, and can end in code running as the user. So a request must name a host
this server is served at (a loopback name, an IP address, or a host its URL
settings name) and, where a browser says which page sent it, come from the
app.

An IP address passes as a host because a page can be same-origin with it only
if this server served the page.

A local-network name passes too: one with no dot, or one under ``.local``,
``.lan``, ``.internal`` or ``.home.arpa``. No public DNS zone serves these, so a
page elsewhere cannot point a name of its own like this at this server, and a
page on another site still fails on its Origin. The app is taken from such a
name, or from an address that is not public, only at the app's own port: the
web app's port, and not the ports where computers' previews are served under
the same name. That holds where the request names the same host, or names a
local-network host listed in the URL settings, as the web app's proxy does.

Processes and clients that are not browsers (the mobile app, the ``la`` CLI)
send no Origin and pass. Who of them is the owner is not decided here.

Docker computers dial this server as ``host.docker.internal`` (Podman's as
``host.containers.internal``), and that name passes only with no Origin. A
browser puts an Origin on every write and every websocket, so a page cannot
send one of those without it. Rebinding gets a page
no further: it can only rebind a name of its own, which the Host check refuses,
and a no-cors read of this name is as blind as one of 127.0.0.1. Any container
on the machine can use that name, and name any host, so who is the owner is not
decided here but by the secret the app holds (``owner_requests``).
"""

from __future__ import annotations

import ipaddress
import json
import logging
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from starlette.types import ASGIApp, Receive, Scope, Send

from src.config.urls import CONTAINER_ALIASES, hostname_of, is_loopback_name, origin_of
from src.server.utils.secret_redactor import redact_capability_paths
from src.utils import refusals

logger = logging.getLogger(__name__)

#: Where the web app's dev server (``pnpm dev``, ``make dev-web``) serves it
#: unless PUBLIC_APP_URL says otherwise.
_DEV_SERVER_ORIGINS = ("http://localhost:5173", "http://127.0.0.1:5173")
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_OPAQUE_ORIGIN = "null"
#: Names only a local network resolves: mDNS (RFC 6762), the home-network zone
#: (RFC 8375), ICANN's private-use TLD, and the router-served ``.lan``, which no
#: public zone delegates.
_LOCAL_SUFFIXES = (".local", ".lan", ".internal", ".home.arpa")
_DEFAULT_PORTS = {"http": 80, "https": 443}

# A refusal names the host or origin it refused, so the person at the app sees
# what to set. The page that sent the request learns only what it sent, and a
# value is named only when it is made of host-name characters, so the body
# never carries markup; the log carries any value.
_NAMEABLE_HOST = re.compile(r"[a-z0-9._:-]{1,253}")
_NAMEABLE_ORIGIN = re.compile(r"https?://[a-z0-9._:\[\]-]{1,262}")
_REFUSAL_CODE = {"host": "host_not_allowed", "origin": "origin_not_allowed"}
_GUARD = {"host": "host.not_allowed", "origin": "origin.not_allowed"}
_REMEDY = {
    "host": "add it to SERVER_ALLOWED_HOSTS, or set SERVER_BASE_URL or PUBLIC_APP_URL to it",
    "origin": "set PUBLIC_APP_URL to the URL the app is opened at",
}
# Bounds what a stream of made-up headers can cost in memory and in log lines.
_LOGGED_VALUES_CAP = 256
_LOGGED_VALUE_CHARS = 200


def _loggable(value: str) -> str:
    """*value* as one safe log token: repr escapes control and non-printable
    characters, so a header cannot forge a log line."""
    if len(value) <= _LOGGED_VALUE_CHARS:
        return repr(value)
    return f"{value[:_LOGGED_VALUE_CHARS]!r}...(truncated)"


def _is_ip(hostname: str) -> bool:
    try:
        ipaddress.ip_address(hostname)
    except ValueError:
        return False
    return True


def _is_local_name(hostname: str) -> bool:
    """Whether *hostname* is one only a local network resolves: a single label
    a browser does not read as an IPv4 address, or a name under a local suffix.
    An IPv6 address is no name: whether it is public is for its caller to ask."""
    if not hostname or ":" in hostname:
        return False
    if "." not in hostname:
        return not hostname.isdigit() and not hostname.startswith("0x")
    return hostname.endswith(_LOCAL_SUFFIXES)


def _is_local_host(hostname: str) -> bool:
    """A name only this machine or its network answers, or an address that is
    not public: what a page on the internet cannot be served from."""
    if is_loopback_name(hostname) or _is_local_name(hostname):
        return True
    try:
        return not ipaddress.ip_address(hostname).is_global
    except ValueError:
        return False


def _port_of(origin: str) -> int | None:
    """The port an http or https origin is served at, its scheme's own when it
    names none; None for any other origin or one that does not parse."""
    try:
        parts = urlsplit(origin)
        port = parts.port
    except ValueError:
        return None
    default = _DEFAULT_PORTS.get(parts.scheme)
    if default is None or not parts.hostname:
        return None
    return default if port is None else port


def _written_plain(name: str) -> bool:
    """Whether a host was written without a trailing dot. With one, a name with
    no dot is looked up in public DNS as a top-level domain, skipping the
    network's own search domains."""
    return not name.endswith(".")


def _refusal_detail(refused: str, host: str, origin: str) -> dict[str, str]:
    """What the person at the app is told: the setting to change, and the host
    or origin that was refused when it can be named safely."""
    if refused == "host":
        name = hostname_of(host) or ""
        named = name if _NAMEABLE_HOST.fullmatch(name) else ""
        message = (
            f"This server does not answer requests sent to {named or 'this host'}. "
            "If that is the address you open the app at, set PUBLIC_APP_URL to it; for any "
            f"other client, add {named or 'the host name'} to SERVER_ALLOWED_HOSTS. "
            "Then restart the server."
        )
    else:
        page = origin_of(origin) or ""
        named = page if _NAMEABLE_ORIGIN.fullmatch(page) else ""
        message = (
            f"This server does not take requests from pages at {named or 'this address'}. "
            "If that is the address you open the app at, set PUBLIC_APP_URL to it and "
            "restart the server."
        )
    return {"code": _REFUSAL_CODE[refused], "message": message}


@dataclass(frozen=True)
class GuardConfig:
    """What the guard takes past loopback names, ``*.localhost``, IP addresses
    and each request's own origin.

    ``app_origins`` are where the web app is served when that is not this
    server's own origin (a dev server). ``app_hosts`` are the host names this
    server is reached at: its URL settings' hosts, and a proxy's that rewrites
    Host.
    """

    app_origins: frozenset[str]
    app_hosts: frozenset[str]

    @classmethod
    def from_env(cls) -> GuardConfig | None:
        """The open-source server's guard, or None on a multi-user server,
        which takes no request without a token and leaves origins to CORS."""
        from src.config import env, settings

        if settings.multi_user():
            return None
        # SERVER_LOOPBACK_URL is where this server calls itself (report-backs,
        # the PDF renderer, the egress relay), which may name a host.
        urls = (env.SERVER_BASE_URL, env.PUBLIC_APP_URL, env.SERVER_SANDBOX_URL, env.SERVER_LOOPBACK_URL)
        origins = (env.SERVER_BASE_URL, env.PUBLIC_APP_URL, *_DEV_SERVER_ORIGINS)
        return cls(
            app_origins=frozenset(filter(None, map(origin_of, origins))),
            # SERVER_ALLOWED_HOSTS is read stripped and lower-cased.
            app_hosts=frozenset(
                (*filter(None, map(hostname_of, urls)), *(h.rstrip(".") for h in env.SERVER_ALLOWED_HOSTS))
            ),
        )

    def describe(self) -> str:
        """What the guard accepts, so a refusal's log line can be read against it."""
        return (
            "Open-source server: answering requests to loopback names, *.localhost, IP "
            "addresses, local-network names (no dot, or under .local, .lan, .internal, "
            f".home.arpa) and the hosts {sorted(self.app_hosts)} (SERVER_BASE_URL, "
            "PUBLIC_APP_URL, SERVER_SANDBOX_URL, SERVER_LOOPBACK_URL, SERVER_ALLOWED_HOSTS); "
            "from pages at each "
            f"host's own origin and {sorted(self.app_origins)} (SERVER_BASE_URL, "
            "PUBLIC_APP_URL, the dev server), and from pages at those origins' ports "
            "on a local-network name or an address that is not public"
        )


class LoopbackOriginGuard:
    """Refuses what a web page could send, before anything else handles it.

    ``config`` is what it takes past loopback names, IP addresses and each
    request's own origin. ``opaque_origin_routes`` are the routes whose URL is
    the whole credential: their documents run on an opaque origin and read
    through them with ``Origin: null``, which nothing else may use.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        config: GuardConfig,
        opaque_origin_routes: re.Pattern[str],
    ) -> None:
        self.app = app
        self._app_origins = config.app_origins
        self._app_hosts = config.app_hosts
        self._app_ports = frozenset(filter(None, map(_port_of, config.app_origins)))
        self._opaque_origin_routes = opaque_origin_routes
        # Logging only: which refused values this process has already named.
        self._logged: set[tuple[str, str]] = set()
        self._logged_full = False

    def _serves(self, hostname: str | None, plain: bool) -> bool:
        """Whether this server is reached at *hostname*, written *plain* (with
        no trailing dot) or not."""
        if not hostname:
            return False
        return (
            is_loopback_name(hostname)
            or _is_ip(hostname)
            or hostname in self._app_hosts
            or (plain and _is_local_name(hostname))
        )

    def _local_app_origin(self, origin: str, hostname: str, plain: bool) -> bool:
        """Whether *origin* is the web app opened on the local network: the
        app's port on a host no page on the internet is served from, reached at
        that same host, or through a proxy that names this server by a
        local-network name its settings list (the web app's dev proxy)."""
        port = _port_of(origin)
        if port is None or port not in self._app_ports:
            return False
        if not _written_plain(urlsplit(origin).hostname or ""):
            return False
        page = hostname_of(origin)
        if not page:
            return False
        if page == hostname:
            return is_loopback_name(page) or _is_ip(page) or (plain and _is_local_name(page))
        proxied = plain and hostname in self._app_hosts and _is_local_name(hostname)
        return proxied and _is_local_host(page)

    def _refusal(self, scope: Scope) -> str | None:
        headers = {k: v for k, v in scope.get("headers") or ()}
        host = headers.get(b"host", b"").decode("latin-1")
        origin = headers.get(b"origin", b"").decode("latin-1")
        hostname = hostname_of(host)
        plain = _written_plain(host.partition(":")[0])
        # An alias passes as containers write it: with a trailing dot it is
        # judged as any other name.
        if hostname in CONTAINER_ALIASES and plain:
            return "origin" if origin else None
        if not self._serves(hostname, plain):
            return "host"
        if not origin:
            return None
        if origin == _OPAQUE_ORIGIN:
            allowed = (
                scope["type"] == "http"
                and scope.get("method") in _SAFE_METHODS
                and self._opaque_origin_routes.match(scope["path"]) is not None
            )
            return None if allowed else "origin"
        scheme = {"wss": "https", "ws": "http"}.get(scope["scheme"], scope["scheme"])
        if origin == f"{scheme}://{host}" or origin in self._app_origins:
            return None
        if self._local_app_origin(origin, hostname, plain):
            return None
        return "origin"

    def _log_refusal(self, scope: Scope, refused: str) -> None:
        """Names each refused Host or Origin at WARNING, at most once a minute
        each, so an operator sees what to add without a log line per request."""
        name = refused.encode()
        raw = next((v for k, v in scope.get("headers") or () if k == name), b"")
        value = raw.decode("latin-1")[: _LOGGED_VALUE_CHARS + 1]
        key = (refused, value)
        if key not in self._logged and len(self._logged) >= _LOGGED_VALUES_CAP:
            if not self._logged_full:
                self._logged_full = True
                refusals.refused(
                    logger,
                    _GUARD[refused],
                    "Refused requests with %d distinct Host or Origin values; "
                    "further values are not logged",
                    _LOGGED_VALUES_CAP,
                )
            logger.debug("Refused a request with %s %s", refused, _loggable(value))
            return
        self._logged.add(key)
        refusals.refused(
            logger,
            _GUARD[refused],
            "Refused a request with %s %s (%s %s): not one this server is "
            "configured for; to allow it, %s",
            refused.capitalize(),
            _loggable(value),
            scope["type"],
            _loggable(redact_capability_paths(scope["path"])),
            _REMEDY[refused],
            key=value,
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        refused = self._refusal(scope)
        if refused is None:
            await self.app(scope, receive, send)
            return
        self._log_refusal(scope, refused)
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return
        headers = {k: v for k, v in scope.get("headers") or ()}
        detail = _refusal_detail(
            refused,
            headers.get(b"host", b"").decode("latin-1"),
            headers.get(b"origin", b"").decode("latin-1"),
        )
        body = json.dumps({"detail": detail}).encode()
        await send(
            {
                "type": "http.response.start",
                "status": 403,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode()),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})
