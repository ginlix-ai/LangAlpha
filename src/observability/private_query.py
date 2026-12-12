"""Request URLs that hold user content: a file in the query, a subagent in the path.

The file mount's daemon names the file it reads or saves in ``path=`` and
``to=``, and the file panel and a share link name files the same way. An
automation's file is named after the automation and a subagent's after the
subagent, which operator records leave out
(``harness.core.paths.logged_path``). The two records that would otherwise
keep the whole URL, uvicorn's access line and the server span, keep its path
alone for every mount request and for any request whose query names a file in
the automations or subagents folder. The Subagents pane's routes name the
subagent in the path itself, which both records keep as the route spells it,
``/subagents/{name}``.

Any other URL keeps its query, less the value of each parameter that carries
a credential (``redact_credentials``): a browser's WebSocket cannot set a
header, so a session token rides ``?token=``, and an OAuth callback, a signed
link or a vendor call carries its secret the same way.
"""

from __future__ import annotations

import functools
import logging
import posixpath
import re
from typing import Any
from urllib.parse import unquote_plus

from src.utils.error_text import (
    CAPABILITY_PATH_RE,
    is_credential_param,
    redact_key_shapes,
    redact_url_credentials,
)


@functools.cache
def _markers() -> tuple[str, tuple[str, ...]]:
    # On first use: these modules sit in the agent package, whose import
    # pulls in the agent, and this one loads with the logging setup.
    from harness.core.paths import SandboxLayout
    from harness.core.sandbox.livefs_runtime.protocol import PREFIX

    folders = (SandboxLayout.AUTOMATIONS_DIR, SandboxLayout.USER_AGENTS_DIR)
    return f"{PREFIX}/", tuple(f"/{posixpath.basename(folder)}/" for folder in folders)


def _as_a_path(query: str) -> str:
    """The query as the file routes read a path in it, or more: a ``file:``
    URL is percent-decoded a second time there, and backslashes are slashes."""
    for _ in range(4):
        decoded = unquote_plus(query)
        if decoded == query:
            break
        query = decoded
    return query.replace("\\", "/")


def is_private(path: str, query: str) -> bool:
    mount, folders = _markers()
    # Anywhere in the path, so a server mounted under a root path matches
    # too; anywhere in the decoded query, so any spelling of the folder does.
    # A false match only loses a query string from a log line.
    decoded = _as_a_path(query)
    return mount in path or any(folder in decoded for folder in folders)


# To the end of the path: the routes take ``{name:path}``, so a name may hold a slash.
_NAMED_PATH = re.compile(r"(/api/v1/subagents/)[^?#]+")


def _fold_names(target: str) -> str:
    return _NAMED_PATH.sub(r"\1{name}", target)


_REDACTED = "***"
_CREDENTIAL_HEADERS = frozenset({
    "authorization", "proxy-authorization", "cookie", "set-cookie", "sec-websocket-protocol",
})


def redact_credentials(text: str) -> str:
    """``text`` with the userinfo of every URL in it dropped and the value of
    each credential query parameter replaced, and the credential segment of a
    file or artifact grant in a path masked; every other parameter is kept as
    it was."""
    return _mask_capability_paths(redact_url_credentials(text, _REDACTED))


def _mask_capability_paths(text: str) -> str:
    return CAPABILITY_PATH_RE.sub(rf"\1{_REDACTED}", text)


def _mask_pairs(query: str) -> str:
    """``query`` with the whole value of each credential parameter, up to the
    next ``&``, replaced, whatever it holds."""
    if "=" not in query:
        return query
    pairs = []
    for pair in query.split("&"):
        name, eq, _value = pair.partition("=")
        pairs.append(f"{name}={_REDACTED}" if eq and is_credential_param(name) else pair)
    return "&".join(pairs)


def redact_query(query: str) -> str:
    """A query string alone (no ``?``), as a request sent it: the whole value
    of each credential parameter replaced (``_mask_pairs``), then the rest as
    ``redact_credentials`` treats text."""
    if "=" not in query:
        return query
    return redact_credentials(f"?{_mask_pairs(query)}")[1:]


def redact_url(url: str) -> str:
    """One URL, as a client sends it: the parameters of its query and its
    fragment masked as ``redact_query`` masks them, then the whole as
    ``redact_credentials`` treats text, which drops a userinfo. The second
    pass only masks more, so a URL split in an odd place loses nothing to
    the first."""
    base, hash_, fragment = url.partition("#")
    head, marker, query = base.partition("?")
    return redact_credentials(
        f"{head}{marker}{_mask_pairs(query)}{hash_}{_mask_pairs(fragment)}"
    )


def _logged_target(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    path, marker, query = value.partition("?")
    if not marker:
        return _fold_names(redact_credentials(value))
    if is_private(path, query):
        return _fold_names(_mask_capability_paths(path))
    return _fold_names(f"{redact_credentials(path)}?{redact_query(query)}")


class AccessLogQueryFilter(logging.Filter):
    """Drops the query from uvicorn's access line for those paths, a
    subagent's name from its path, and a credential's value from any other
    query. uvicorn logs the request target among the record's args and formats
    them only when a handler emits it; its access formatter reads them by
    position, so they are rewritten in place. Every string arg is checked, not
    a position, so a change in uvicorn's arguments leaves them out still. The
    WebSocket handshake line (``"WebSocket /path?query" [accepted]``) is
    logged on ``uvicorn.error`` the same way, and at DEBUG the handshake's
    headers one per line (``"< %s: %s"``), whose credentials lose their
    value."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if not isinstance(args, tuple):
            return True
        if len(args) == 2 and isinstance(args[0], str) and args[0].lower() in _CREDENTIAL_HEADERS:
            record.args = (args[0], _REDACTED)
        else:
            record.args = tuple(_logged_target(arg) for arg in args)
        return True


def _redact_logged(text: str) -> str:
    return redact_key_shapes(redact_credentials(text))


_WHOLE_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://\S+")


def _is_url(arg: Any) -> bool:
    """Whether a log record's arg is one URL: a URL object (``httpx.URL``,
    ``yarl.URL``) or a string that is a URL and nothing else."""
    if isinstance(arg, str):
        return _WHOLE_URL.fullmatch(arg) is not None
    return type(arg).__name__ == "URL"


class CredentialLogFilter(logging.Filter):
    """A handler's filter for every other line: one that names a URL in its
    message, or among its args as a string or a URL object (an HTTP client
    logs ``httpx.URL``), loses its userinfo and the value of each credential
    parameter in it, and a key or bearer token quoted in it (a provider's
    error echoing the request) is masked as error text is.
    Such a record is rendered then, so its message no longer needs its args;
    any other record is left as it was. A record's traceback is rendered here
    too, as its formatter would, and loses the same: the exception's message
    is in it again, with every chained one."""

    _exceptions = logging.Formatter()

    def filter(self, record: logging.LogRecord) -> bool:
        # A URL among the args is redacted whole before it is rendered, where
        # its parameters can still be told apart.
        args = record.args
        if isinstance(args, tuple) and any(_is_url(arg) for arg in args):
            record.args = tuple(redact_url(str(arg)) if _is_url(arg) else arg for arg in args)
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001 - the handler reports a broken record itself
            return True
        redacted = _redact_logged(message)
        if redacted != message:
            record.msg, record.args = redacted, None
        if record.exc_info and not record.exc_text:
            record.exc_text = self._exceptions.formatException(record.exc_info)
        if record.exc_text:
            record.exc_text = _redact_logged(record.exc_text)
        if record.stack_info:
            record.stack_info = _redact_logged(record.stack_info)
        return True


def drop_span_query(span: Any, scope: dict[str, Any]) -> None:
    """A ``server_request_hook``: the server span of such a request keeps
    the URL without its query, and a subagent's name leaves its path; any
    other request's query keeps every parameter but a credential's value. The
    span itself stays, with its latency.

    The instrumentation has set the URL attributes by now, under whichever
    semantic conventions it emits (``http.url`` holds the decoded query,
    ``url.query`` the raw one), and a span attribute cannot be removed, only
    overwritten."""
    if not span.is_recording():
        return
    path = scope.get("path") or ""
    query = (scope.get("query_string") or b"").decode("latin-1")
    private = is_private(path, query)
    attributes = getattr(span, "attributes", None) or {}
    for key in ("http.url", "url.full", "http.target", "url.path"):
        value = attributes.get(key)
        if isinstance(value, str):
            kept = _fold_names(
                _mask_capability_paths(value.partition("?")[0])
                if private
                else _redact_with_raw_query(value, path, query)
            )
            if kept != value:
                span.set_attribute(key, kept)
    value = attributes.get("url.query")
    if isinstance(value, str):
        kept = "" if private else redact_query(value)
        if kept != value:
            span.set_attribute("url.query", kept)


def _redact_with_raw_query(value: str, path: str, query: str) -> str:
    """A server span's URL attribute, redacted, with the query that follows
    ``path`` in it replaced by the raw ``query`` redacted. The instrumentation
    writes that query percent-decoded, where an escaped ``&``, space or quote
    inside a value reads as the value's end; the raw one keeps each value
    whole. The first place ``path`` is followed by ``?`` is taken as the
    query's start, so no more of the decoded text than the path is kept."""
    cut = value.find(f"{path}?") if query else -1
    if cut < 0:
        return redact_credentials(value)
    return f"{redact_credentials(value[: cut + len(path)])}?{redact_query(query)}"


def redact_client_span(span: Any, request: Any = None) -> None:
    """An HTTP client's ``request_hook``: an outbound request's span keeps its
    URL without the userinfo before its host or the value of any credential
    parameter. Some vendors take their key in the query (``apikey=``,
    ``token=``, a presigned URL's signature), and the instrumentation's own
    redaction knows only a few signature names. It has set the URL attributes
    when the span opens, before this hook runs."""
    if not span.is_recording():
        return
    attributes = getattr(span, "attributes", None) or {}
    for key in ("http.url", "url.full"):
        value = attributes.get(key)
        if isinstance(value, str):
            kept = redact_url(value)
            if kept != value:
                span.set_attribute(key, kept)


async def redact_client_span_async(span: Any, request: Any = None) -> None:
    """``redact_client_span`` for an async client, whose hook must be a coroutine."""
    redact_client_span(span, request)
