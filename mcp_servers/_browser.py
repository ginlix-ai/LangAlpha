"""Scrapling fetch + browser-session lifecycle, shared by the scrape MCP server
and the in-process crawler.

Sessions are driven directly rather than through ``DynamicFetcher.async_fetch``
so ``close()`` can be shielded from cancellation: an outer ``asyncio.wait_for``
timeout otherwise cancels teardown mid-flight and orphans Chromium helpers.

Sandbox-runnable: scrapling imports inside the functions that use it, the same
rule the MCP server files follow. Logging is the caller's job — pass
``on_close_error`` to observe a teardown failure.

``url_block_reason`` lives here rather than beside the crawler's copy because
callers of these fetchers run in sandboxes, where only ``mcp_servers/`` and a
couple of ``src`` packages exist.
"""

from __future__ import annotations

import asyncio
import ipaddress
import time
from typing import Any, Callable
from urllib.parse import urlparse

#: ``(exception, post_cancel)`` — ``post_cancel`` marks the shielded close task
#: failing after the caller was already cancelled, where nothing can be raised.
CloseErrorHook = Callable[[BaseException, bool], None]

# What scrapling's own fetcher follows by default, and how often it tries.
_MAX_REDIRECTS = 30
_ATTEMPTS = 3
_RETRY_DELAY_S = 1.0

#: The most of a page the HTTP-only fetch keeps, and receives, the PDF
#: extractor's cap: past it the page is left to the browser tiers.
_MAX_PAGE_BYTES = 20 * 1024 * 1024


class PageTooLarge(Exception):
    """The HTTP-only fetch's page passed ``_MAX_PAGE_BYTES``."""


# Chromium's switch keeping WebRTC to proxied connections: it takes the
# policy as its value.
_WEBRTC_PROXIED_ONLY = ("--force-webrtc-ip-handling-policy=disable_non_proxied_udp",)


def _page_html(page: Any) -> str:
    return page.body.decode(page.encoding or "utf-8", errors="replace")


def url_block_reason(url: str) -> str | None:
    """Why this URL must not be fetched, or None if it may be.

    The scrapling tiers drive their own transports, so the httpx-level guard
    never sees them and this is the whole SSRF check on this path. Semantics
    match the crawler's ``_validate_url``: literal addresses only, since a
    hostname's resolution is not known until the fetch. Total by construction —
    a malformed URL is a reason string, never a raise.
    """
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname or ""
    except ValueError as e:
        return f"unparseable URL ({e})"

    if parsed.scheme not in ("http", "https"):
        return f"URL must be http(s), got scheme {parsed.scheme!r}"
    if hostname in ("", "localhost"):
        return "access to localhost is not allowed"

    try:
        addr = ipaddress.ip_address(hostname)
    except ValueError:
        return None  # a name, not a literal address
    if (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_reserved
        or addr.is_unspecified
    ):
        return f"access to private/reserved address {hostname} is not allowed"
    return None


async def fetch_fast(
    url: str, *, timeout_s: float, proxy: str | None = None
) -> tuple[Any, str, int]:
    """HTTP-only fetch via curl_cffi — no browser, so no teardown to shield.

    What scrapling's ``AsyncFetcher.get`` sends with ``stealthy_headers``
    (curl's Chrome impersonation and a search-engine referer, three attempts a
    second apart), on a session of our own: the one scrapling opens reads the
    environment's proxy settings. With ``proxy``, every connection the fetch
    opens, each redirect's included, goes through that proxy and the
    environment's settings, ``no_proxy`` among them, are not read, so none can
    route a host past it; without, they are, as scrapling's are.

    Raises ``PageTooLarge``, unretried, once the page passes
    ``_MAX_PAGE_BYTES`` as received or as inflated.
    """
    from curl_cffi.const import CurlECode, CurlOpt
    from curl_cffi.curl import CURL_WRITEFUNC_ERROR, CurlError
    from curl_cffi.requests import AsyncSession
    from scrapling.engines.toolbelt.convertor import ResponseFactory

    # curl receives at most the cap. Chrome's Accept-Encoding is part of the
    # impersonation, so a compressed page is inflated, but curl inflates in
    # small pieces, each handed to ``keep`` before the next: the transfer is
    # aborted as soon as the page passes the cap, however far it would inflate.
    async with AsyncSession(
        trust_env=proxy is None,
        curl_options={CurlOpt.MAXFILESIZE_LARGE: _MAX_PAGE_BYTES},
    ) as session:
        for attempt in range(1, _ATTEMPTS + 1):
            body = bytearray()
            over = False

            def keep(chunk: bytes) -> int:
                nonlocal over
                if len(body) + len(chunk) > _MAX_PAGE_BYTES:
                    over = True
                    return CURL_WRITEFUNC_ERROR
                body.extend(chunk)
                return len(chunk)

            try:
                response = await session.get(
                    url,
                    proxy=proxy,
                    impersonate="chrome",
                    headers={"referer": "https://www.google.com/"},
                    allow_redirects=True,
                    max_redirects=_MAX_REDIRECTS,
                    timeout=timeout_s,
                    content_callback=keep,
                )
                break
            except CurlError as e:
                if over or getattr(e, "code", None) == CurlECode.FILESIZE_EXCEEDED:
                    raise PageTooLarge(
                        f"the page passed {_MAX_PAGE_BYTES} bytes"
                    ) from e
                if attempt == _ATTEMPTS:
                    raise
                await asyncio.sleep(_RETRY_DELAY_S)
    response.content = bytes(body)
    page = ResponseFactory.from_http_request(response, {})
    return page, _page_html(page), page.status


def make_session(
    mode: str,
    *,
    timeout_ms: float,
    disable_resources: bool = True,
    network_idle: bool = True,
    proxy: str | None = None,
) -> Any:
    """Unstarted browser session: ``"browser"`` drives Chromium, else
    patchright's stealth Chromium.

    With ``proxy``, the browser sends every request through it, loopback
    included (Playwright takes loopback off Chromium's implicit bypass list),
    and WebRTC, which no proxy setting reaches over UDP, may only use
    connections that go through it.
    """
    if mode == "browser":
        from scrapling.engines._browsers._controllers import AsyncDynamicSession

        return AsyncDynamicSession(
            headless=True,
            disable_resources=disable_resources,
            network_idle=network_idle,
            timeout=timeout_ms,
            proxy=proxy,
            extra_flags=None if proxy is None else list(_WEBRTC_PROXIED_ONLY),
        )

    from scrapling.engines._browsers._stealth import AsyncStealthySession

    return AsyncStealthySession(
        headless=True,
        network_idle=network_idle,
        timeout=timeout_ms,
        proxy=proxy,
        # scrapling's own block_webrtc adds a bare switch beside the policy.
        extra_flags=None if proxy is None else list(_WEBRTC_PROXIED_ONLY),
    )


# A hung Playwright/Camoufox close would otherwise stall the caller (bulk
# fetches wait for a cancelled fetch's teardown) until the whole-server kill;
# past this deadline the close keeps running detached.
_CLOSE_DEADLINE_S = 15.0


async def fetch_with_session(
    session: Any,
    url: str,
    *,
    on_close_error: CloseErrorHook | None = None,
    close_deadline: float | None = None,
    **fetch_kwargs: Any,
) -> tuple[Any, str, int]:
    """Start a session, fetch one URL, then tear down without losing the browser.

    Two hazards the plain ``async with``/``close()`` shape gets wrong:
      - ``asyncio.shield(coro)`` only protects a Task, so close() is scheduled
        as an explicit task first; on outer cancellation it keeps running in
        the background and its exception is handed to ``on_close_error``
        instead of surfacing as "Task exception was never retrieved".
      - Scrapling's ``start()`` wraps the browser spawn in ``except Exception``,
        which misses CancelledError: cancel-during-start leaves ``playwright``
        set but ``_is_alive`` False, and close() early-returns on that guard,
        leaking the node driver. Forcing the flag runs the teardown branches,
        which are idempotent on None-valued context/browser.
    """
    try:
        await session.start()
        page = await session.fetch(url, **fetch_kwargs)
        return page, _page_html(page), page.status
    finally:
        if getattr(session, "playwright", None) is not None and not getattr(
            session, "_is_alive", True
        ):
            session._is_alive = True  # unblock close()'s guard clause
        # ``close_deadline`` (absolute time.monotonic()) lets the caller charge
        # teardown to its own call budget: a fetch cancelled at its bound would
        # otherwise ADD the full close wait on top, and chained across a batch's
        # waves that overshoot crosses the client's whole-process kill.
        wait_s = _CLOSE_DEADLINE_S
        if close_deadline is not None:
            wait_s = max(0.0, min(wait_s, close_deadline - time.monotonic()))
        close_task = asyncio.create_task(session.close())
        try:
            await asyncio.wait_for(asyncio.shield(close_task), wait_s)
        except (TimeoutError, asyncio.CancelledError):
            close_task.add_done_callback(
                lambda task: _report_post_cancel(task, on_close_error)
            )
        except Exception as e:  # noqa: BLE001 - teardown must never mask the fetch
            if on_close_error is not None:
                on_close_error(e, False)


def _report_post_cancel(task: asyncio.Task, hook: CloseErrorHook | None) -> None:
    # Reads the exception even without a hook — that read is what stops asyncio
    # logging "Task exception was never retrieved".
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None and hook is not None:
        hook(exc, True)
