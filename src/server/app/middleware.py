"""The app's middleware, added in the order Starlette runs it backwards, and
the preview proxy around the stack they build."""

import logging
import re
from uuid import uuid4

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.middleware.gzip import GZipMiddleware, GZipResponder

from harness.core.sandbox.livefs_runtime.protocol import PREFIX as LIVEFS_PREFIX
from src.packs import HttpPart
from src.server.preview_proxy import install_preview_proxy
from src.config.settings import get_allowed_origins
from src.server.services import activity
from src.server.services.cli_calls import CliCallRecorder
from src.server.services.membership import MembershipReadScope
from src.server.utils.request_client import RequestClientMiddleware
from src.server.utils.api import find_malformed_route_ids  # TEMP (malformed-id-diag)
from src.server.utils.error_sanitization import COMPUTER_UNREACHABLE_HEADER
from src.utils.refusals import refused

logger = logging.getLogger("src.server.app.setup")


class RequestIDMiddleware:
    """Add request ID for tracing without using BaseHTTPMiddleware"""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        # Let OPTIONS requests pass through immediately for CORS preflight
        if scope.get("method") == "OPTIONS":
            await self.app(scope, receive, send)
            return

        trace_id = str(uuid4())
        scope["state"] = {"trace_id": trace_id}
        activity.bind_request(scope)

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-trace-id", trace_id.encode()))
                message["headers"] = headers
            await send(message)

        await self.app(scope, receive, send_wrapper)


class MalformedIdDiagnosticMiddleware:
    """TEMP (malformed-id-diag): log non-UUID workspace/thread ids with their Referer.

    Pairs with the ``db_get_workspace`` UUID guard. When a file/dir name from the
    SPA file tree reaches a workspace_id/thread_id slot the request now 404s
    cleanly; this records the bad value, route, and Referer/User-Agent so the
    next real prod occurrence names the SPA page that built it. Remove (with
    ``find_malformed_route_ids``) once the frontend writer is identified.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope.get("method") != "OPTIONS":
            try:
                findings = find_malformed_route_ids(
                    scope.get("path", ""), scope.get("query_string", b"")
                )
                if findings:
                    headers = {
                        k.decode("latin-1").lower(): v.decode("latin-1")
                        for k, v in scope.get("headers", [])
                    }
                    # %r on every user-controlled field so repr() escapes any
                    # embedded CR/LF (the ASGI path is percent-decoded, so a
                    # %0a in the URL would otherwise forge a log line); length
                    # caps bound the log volume an attacker can spam.
                    path = scope.get("path", "")[:512]
                    referer = headers.get("referer", "")[:256]
                    user_id = headers.get("x-user-id", "")[:128]
                    ua = headers.get("user-agent", "")[:256]
                    for slot, value in findings:
                        logger.warning(
                            "[malformed-id-diag] %s=%r path=%r "
                            "referer=%r user_id=%r ua=%r",
                            slot,
                            value[:256],
                            path,
                            referer,
                            user_id,
                            ua,
                        )
            except Exception:  # noqa: BLE001 — diagnostics must never break a request
                pass
        await self.app(scope, receive, send)


#: The prefixes the packs keep from GZip, set where their routers are included.
_pack_gzip_exempt: tuple[str, ...] = ()


def exempt_from_gzip(https: tuple[HttpPart, ...]) -> None:
    """Keep the prefixes the packs name from GZip, once their routers are in."""
    global _pack_gzip_exempt
    _pack_gzip_exempt = tuple(
        prefix for http in https for prefix in http.gzip_exempt_prefixes
    )


def _gzip_exempt(path: str) -> bool:
    """Whether GZip leaves the response at ``path`` as it is.

    The workspace file download is the file's own bytes, often already
    compressed, and can be gigabytes streamed from a sandbox: compressing it
    spends a worker's CPU for little, and drops the Content-Length the
    client's progress bar needs.

    The file mount's endpoint names a file's version in an ETag, which the
    next save is checked against. A CDN in front of the server (Cloudflare
    for one) asks for gzip whatever its client asked, and decompressing for
    the daemon, which asks for no encoding, weakens or drops that tag.

    The Drive's file content and the files on a chat's posts answer ranges,
    whose Content-Range counts the stored bytes: compressed, the bytes sent no
    longer match it.

    A pack adds the prefixes of its own such responses.
    """
    return (
        path.endswith("/files/download")
        or (path.startswith(("/api/v1/drive/", "/api/v1/threads/")) and path.endswith("/content"))
        or path.startswith("/api/v1/drive-pages/")
        or path.startswith(f"{LIVEFS_PREFIX}/")
        or path.startswith(_pack_gzip_exempt)
    )


# Compressing this much takes about a millisecond, more than handing it to a
# thread costs.
_GZIP_OFF_LOOP_BYTES = 64 * 1024


class _OffLoopGZip(GZipResponder):
    """Compresses a large body in a thread, where it holds up no other request."""

    _packed: bytes | None = None

    async def send_with_compression(self, message):
        body = message.get("body", b"")
        if len(body) >= _GZIP_OFF_LOOP_BYTES and not (
            self.content_encoding_set or self.content_type_is_excluded
        ):
            # Waited for even when the request is cancelled, which closes the file.
            self._packed = await run_in_threadpool(
                super().apply_compression, body, more_body=message.get("more_body", False)
            )
        await super().send_with_compression(message)

    def apply_compression(self, body, *, more_body):
        if self._packed is None:
            return super().apply_compression(body, more_body=more_body)
        packed, self._packed = self._packed, None
        return packed


class _SelectiveGZip(GZipMiddleware):
    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _gzip_exempt(scope["path"]):
            await self.app(scope, receive, send)
        elif scope["type"] == "http" and "gzip" in Headers(scope=scope).get("Accept-Encoding", ""):
            await _OffLoopGZip(self.app, self.minimum_size, self.compresslevel)(
                scope, receive, send
            )
        else:
            await super().__call__(scope, receive, send)


# Routes whose URL is the whole credential (a grant or share code in the path).
# Their documents run on an opaque origin, so their own reads arrive as
# Origin: null; any origin may read them, and never with credentials, which
# the app's CORS below would add by echoing that origin back.
_URL_CREDENTIAL_ROUTES = re.compile(
    r"/api/v1/(?:wsfiles/g/|artifacts/g/|drive-pages/|public/shared/[^/]+/files/serve/)"
)


def _same_host(origin: str, headers: Headers) -> bool:
    """Whether *origin* names the host the request was sent to, directly or as
    a proxy forwarded it; scheme and port are not compared, so a proxy that
    ends TLS or moves the port still counts."""
    from src.config.urls import hostname_of

    page = hostname_of(origin)
    if not page:
        return False
    sent = [headers.get("host", "")]
    sent += headers.get("x-forwarded-host", "").split(",")
    for part in headers.get("forwarded", "").replace(",", ";").split(";"):
        name, _, value = part.strip().partition("=")
        if name.lower() == "host":
            sent.append(value.strip('"'))
    return any(hostname_of(host.strip()) == page for host in sent if host.strip())


class _CORSMiddleware(CORSMiddleware):
    def __init__(self, app, **options):
        super().__init__(app, **options)
        self._url_credential = CORSMiddleware(
            app, allow_origins=["*"], allow_methods=["GET", "HEAD"]
        )

    def _note_refused_origin(self, scope) -> None:
        """Log a page's origin CORS will not answer: the browser fails such a
        request without saying why to the server."""
        headers = Headers(scope=scope)
        origin = headers.get("origin")
        if not origin or self.is_allowed_origin(origin):
            return
        # The browser says whether it treats the request as cross-origin; a
        # client that does not say is taken as same-origin when the hosts match.
        site = headers.get("sec-fetch-site")
        if site in ("same-origin", "none"):
            return
        if site is None and _same_host(origin, headers):
            return
        refused(
            logger,
            "cors.origin",
            "Refused a %s request from a page at %r: the browser gets no CORS "
            "answer for it; add the origin to allowed_origins in config.yaml, or "
            "set PUBLIC_APP_URL to the URL the app is opened at",
            scope.get("method", ""),
            origin[:200],
            key=origin,
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _URL_CREDENTIAL_ROUTES.match(scope["path"]):
            await self._url_credential(scope, receive, send)
            return
        if scope["type"] == "http":
            self._note_refused_origin(scope)
        await super().__call__(scope, receive, send)


def _install_loopback_guard(app: FastAPI) -> None:
    """On an open-source server, which takes a request with no token for its
    owner, ahead of CORS, whose configured list may allow every origin. Its
    settings stay on ``app.state`` for the lifespan to log once logging is
    configured: an INFO line logged while the app is built is dropped."""
    from src.server.app.loopback_guard import GuardConfig, LoopbackOriginGuard

    config = GuardConfig.from_env()
    app.state.loopback_guard = config
    if config is None:
        return
    app.add_middleware(
        LoopbackOriginGuard,
        config=config,
        opaque_origin_routes=_URL_CREDENTIAL_ROUTES,
    )


def cors_options(origins: list[str]) -> dict:
    """The app's CORS origins, and whether a response may carry credentials.

    A listed ``*`` lets any page read responses, so it never comes with
    credentials: with them Starlette echoes each page's own origin back, which
    a browser then sends cookies to. An empty list is the app's own origins.
    """
    from src.config import env
    from src.config.urls import origin_of

    if not origins:
        own = map(origin_of, (env.SERVER_BASE_URL, env.PUBLIC_APP_URL))
        origins = list(dict.fromkeys(filter(None, own)))
    return {"allow_origins": origins, "allow_credentials": "*" not in origins}


def install_middleware(app: FastAPI) -> None:
    """Add the app's middleware, CORS last so it runs first, then put the
    preview proxy around the built stack."""
    # Register GZip compression middleware (compresses JSON responses >= 1KB)
    # at zlib's own default level: Starlette's level 9 spends up to six times as
    # long on a chart's bars to save 6%.
    app.add_middleware(_SelectiveGZip, minimum_size=1000, compresslevel=6)

    # TEMP (malformed-id-diag): log malformed workspace/thread ids + Referer so the next
    # real prod occurrence names the SPA route that built the bad request.
    # To remove (once the frontend writer is identified): delete this call, the
    # MalformedIdDiagnosticMiddleware class above, this module's import of
    # find_malformed_route_ids, then find_malformed_route_ids + its module
    # constants in src/server/utils/api.py and the test file
    # tests/unit/server/utils/test_malformed_route_ids.py. Every site is tagged
    # `malformed-id-diag` — `grep -rn malformed-id-diag src tests` lists them all.
    app.add_middleware(MalformedIdDiagnosticMiddleware)

    # Records every request a computer's `la` makes, with the thread whose command
    # made it (src/server/services/cli_calls.py).
    app.add_middleware(CliCallRecorder)

    # One shared membership read per request (services/membership.py).
    app.add_middleware(MembershipReadScope)
    # Which of our apps sent each request, for computer start telemetry
    # (src/server/utils/request_client.py).
    app.add_middleware(RequestClientMiddleware)

    # Register request ID middleware (will be executed after CORS)
    # Note: In FastAPI, middleware is executed in reverse order (last added = first executed)
    # So we add RequestIDMiddleware first, then CORS, so CORS executes first
    app.add_middleware(RequestIDMiddleware)

    # Add CORS middleware LAST (will be executed FIRST)
    # This ensures CORS headers are properly set for all requests including OPTIONS preflight
    # Allowed origins loaded from config.yaml
    cors = cors_options(get_allowed_origins())
    # Logged by the lifespan: an INFO line logged while the app is built is dropped.
    app.state.cors_origins = cors["allow_origins"]

    app.add_middleware(
        _CORSMiddleware,
        **cors,
        allow_methods=[
            "GET",
            "POST",
            "PUT",
            "PATCH",
            "DELETE",
            "OPTIONS",
        ],  # Use the configured list of methods
        allow_headers=["*"],  # Now allow all headers, but can be restricted further
        # A ranged file download is read by script, which sees only these past the
        # safelisted few when the app is served from another origin; the file panel
        # words an unreachable computer's 503 from the last, and the Drive waits
        # as long as ``Retry-After`` says for a text still being read out.
        expose_headers=[
            "Content-Range",
            "Accept-Ranges",
            "ETag",
            "Retry-After",
            COMPUTER_UNREACHABLE_HEADER,
        ],
    )

    _install_loopback_guard(app)

    # Previews of private sandboxes, picked out by Host before any middleware
    # above sees the request. Installed last, around the stack the tracing wraps.
    install_preview_proxy(app)
