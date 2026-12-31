"""
Crawler backend using Scrapling library.

Implements a three-tier fetching strategy:
  Tier 1 (Fast):    AsyncFetcher.get() -- HTTP-only, TLS impersonation
  Tier 2 (Dynamic): AsyncDynamicSession -- Playwright/patchright Chromium
  Tier 3 (Stealth): AsyncStealthySession -- Camoufox anti-bot bypass

Automatic fallback: Tier 1 -> Tier 2 -> Tier 3 (terminal blocks short-circuit at Tier 1).

Stage-level concurrency: Tier 1 (HTTP) and Tier 2/3 (browser) acquire separate
semaphores. A burst of stuck browser fetches cannot starve fast Tier-1 calls.
The HTTP semaphore is released before any browser-tier wait.

Fetching, browser-session lifecycle and HTML→markdown extraction live in
`mcp_servers/_browser.py` and `mcp_servers/_extract.py`, shared with the scrape
MCP server so the same URL yields the same content whichever path fetched it.
This module owns the tier policy — when to escalate, when to give up — plus the
logging those shared helpers deliberately leave to their caller.

Every tier reaches the network only through an ``egress_proxy``: these engines
resolve names, follow redirects and load subresources in their own stacks, so
the proxy, which dials only public addresses it resolved itself, is the one
place every hop can be checked.
"""

import asyncio
import logging
from typing import Literal, Optional

from mcp_servers._browser import PageTooLarge, fetch_fast, fetch_with_session, make_session
from mcp_servers._extract import extract_markdown
from src.utils.egress_guard import (
    EgressBlockedError,
    EgressResolutionError,
    pin_public_url,
)
from src.utils.guarded_fetch import fetch_host
from src.utils.refusals import refused

from .backend import CrawlOutput
from .egress_proxy import egress_proxy

logger = logging.getLogger(__name__)

# A page naming one of these may need its scripts run to show anything
_SCRIPT_SIGNALS = ("enable javascript", "please enable js")

# Words a challenge or refusal page carries. So does a finished page with a
# Cloudflare script tag, a captcha on its newsletter form or an article naming
# either, so they count only in the title or on a page that shows little text.
_CHALLENGE_SIGNALS = (
    "cloudflare",
    "just a moment",
    "checking your browser",
    "ray id",
    "access denied",
    "403 forbidden",
    "captcha",
)
_CHALLENGE_MAX_SHOWN_CHARS = 1500

# HTTP statuses where retrying through browser tiers won't help. 401 = auth required;
# 451 = legal block. 403 is excluded — some Cloudflare configs return 403 to curl_cffi
# but 200 to Camoufox's full browser fingerprint, so it remains a real recovery path.
_TERMINAL_BLOCK_STATUSES = (401, 451)

# Tier-1 timeout. curl_cffi calls that haven't returned in 15s are dead — release
# the slot rather than hold it for the full 30s. Covers slow international hosts
# and large EDGAR PDFs comfortably.
_TIER1_TIMEOUT_MS = 15000


def _log_close_failure(exc: BaseException, post_cancel: bool) -> None:
    """``fetch_with_session``'s teardown-failure sink.

    tini (init: true in compose) reaps leaked helpers in prod; dev/macOS has no
    init backstop so a failed close leaks until the Python process exits.
    """
    if post_cancel:
        logger.warning(f"Browser session close failed post-cancel: {exc!r}")
    else:
        logger.warning(f"Browser session close failed (init will reap if present): {exc}")


_MAX_FULL_PAGE_CHARS = 400_000


def _html_to_markdown(html: str) -> str:
    """Bound noisy fallback pages before they reach the direct tool."""
    page = extract_markdown(html, trace=logger.debug)
    if page.full_page and len(page.text) > _MAX_FULL_PAGE_CHARS:
        logger.debug("Truncating full-page fallback of %d characters", len(page.text))
        return page.text[:_MAX_FULL_PAGE_CHARS] + "\n\n[... truncated: page exceeded ~100K tokens ...]"
    return page.text


def _needs_browser(html_body: str, status: int) -> bool:
    """Detect if HTTP-only fetch returned blocked/empty content needing browser tiers.

    Returns True for 4xx/5xx (except terminal blocks handled separately by caller),
    near-empty bodies, pages asking for JavaScript, or short pages carrying a
    challenge's words.
    """
    if status >= 400:
        return True
    if not html_body or len(html_body.strip()) < 200:
        return True
    lower = html_body.lower()
    if any(signal in lower for signal in _SCRIPT_SIGNALS):
        return True
    if not _names_a_challenge(lower):
        return False
    title, shown = _title_and_shown_chars(html_body)
    # A refusal can come in the site's full frame of menus, but titles itself.
    return shown < _CHALLENGE_MAX_SHOWN_CHARS or _names_a_challenge(title.lower())


def _names_a_challenge(lower: str) -> bool:
    return any(signal in lower for signal in _CHALLENGE_SIGNALS)


def _title_and_shown_chars(html_body: str) -> tuple[str, int]:
    """The page's title, and how many characters it shows before any script runs."""
    from lxml import etree
    from lxml import html as lxml_html

    try:
        root = lxml_html.document_fromstring(
            html_body.encode("utf-8", "replace"),
            parser=lxml_html.HTMLParser(encoding="utf-8"),
        )
    except etree.ParserError:
        return "", 0
    shown = root.xpath(
        "//body//text()[not(ancestor::script or ancestor::style"
        " or ancestor::noscript or ancestor::template)]"
    )
    return root.findtext(".//title") or "", sum(len(" ".join(text.split())) for text in shown)


def _needs_stealth(
    html_body: str, status: int
) -> Optional[Literal["cloudflare", "blocked"]]:
    """Detect if dynamic fetch hit anti-bot protection.

    Returns "cloudflare" when CF challenge signals are present (Tier 3 should run
    the CF solver), "blocked" for plain 401/403 with no challenge page (Tier 3
    should run without the solver), or None when content is acceptable.
    """
    lower = (html_body or "").lower()
    # Cloudflare challenge — solver may help.
    if "cloudflare" in lower and ("ray id" in lower or "just a moment" in lower):
        return "cloudflare"
    # DataDome / generic JS challenge on a short page.
    if len(lower) < 2000 and ("enable js" in lower or "enable javascript" in lower):
        return "cloudflare"
    # Bare 401/403 with no challenge page — running the CF solver would just log
    # "No Cloudflare challenge found" without helping. Still worth a stealth
    # attempt with a different fingerprint.
    if status in (401, 403):
        return "blocked"
    return None


def _not_the_sites_page(page, html_body: str) -> bool:
    """Whether a browser fetch came back with no page the site served: the
    proxy's empty answer, or the browser's own error page shown for it."""
    return not html_body.strip() or str(getattr(page, "url", "")).startswith("chrome-error:")


def _extract_title(page) -> str:
    """Extract page title from Scrapling response."""
    try:
        title_el = page.css("title::text")
        return title_el.get() or ""
    except Exception:
        return ""


class ScraplingCrawler:
    """Async crawler using Scrapling with tiered fetching and stage-level concurrency."""

    def __init__(
        self,
        timeout: int = 30000,
        disable_resources: bool = True,
        network_idle: bool = True,
        http_concurrency: int = 20,
        browser_concurrency: int = 6,
    ):
        self.timeout = timeout
        self.disable_resources = disable_resources
        self.network_idle = network_idle
        # Stage-level semaphores. Tier 1 (curl_cffi) is cheap so its cap is high;
        # Tier 2/3 (Chromium/Camoufox) bound RAM at ~browser_concurrency * 400MB.
        # Critically: Tier 1 releases its semaphore before any browser wait, so a
        # burst of stuck browser calls cannot block fast HTTP calls.
        self._http_sem = asyncio.Semaphore(http_concurrency)
        self._browser_sem = asyncio.Semaphore(browser_concurrency)

    async def crawl(self, url: str) -> str:
        """Crawl and return markdown."""
        output = await self.crawl_with_metadata(url)
        return output.markdown

    async def crawl_with_metadata(self, url: str) -> CrawlOutput:
        """Crawl with tiered fallback, return CrawlOutput with status + failure_kind."""
        from .extractors.base import _validate_url
        _validate_url(url)

        # --- Tier 1: Fast HTTP fetch (requires curl_cffi) ---
        try:
            page, html_body, status = await self._tier1_fetch(url)

            # Hard blocks — host permanently rejects scrapers. Skip Tier 2/3
            # entirely. Each blocked-host call burns one curl_cffi call instead
            # of spawning two browsers to confirm the same "no".
            if status in _TERMINAL_BLOCK_STATUSES:
                logger.debug(f"Tier 1 terminal block ({status}) for {url}")
                return CrawlOutput(
                    title="",
                    html="",
                    markdown="",
                    status=status,
                    failure_kind="blocked",
                )
            if status == 429:
                logger.debug(f"Tier 1 rate limited for {url}")
                return CrawlOutput(
                    title="",
                    html="",
                    markdown="",
                    status=status,
                    failure_kind="rate_limited",
                )
            if not await asyncio.to_thread(_needs_browser, html_body, status):
                title = _extract_title(page)
                markdown = await asyncio.to_thread(_html_to_markdown, html_body)
                logger.debug(f"Tier 1 (fast) succeeded for {url}")
                return CrawlOutput(
                    title=title, html=html_body, markdown=markdown, status=status
                )
            logger.debug(f"Tier 1 insufficient for {url}, escalating to Tier 2")
        except (EgressResolutionError, ConnectionRefusedError) as e:
            # Hard reachability failures (DNS, conn refused) at Tier 1 mean the
            # host is down. Spawning Chromium and Camoufox to confirm the same
            # would just burn ~800MB and ~10s. Short-circuit to infra_error so
            # the wrapper routes the failure correctly without browser cost.
            logger.debug(f"Tier 1 unreachable for {url}: {e!r}, skipping browsers")
            return CrawlOutput(
                title="", html="", markdown="", failure_kind="infra_error",
            )
        except EgressBlockedError:
            # The URL, or a redirect it led to, names a non-public address.
            # The browser tiers would follow the same chain into the same
            # refusal, so none is spawned.
            raise
        except PageTooLarge:
            host = fetch_host(url)
            refused(
                logger,
                "crawler.page_over_cap",
                "the HTTP-only fetch of a page on %r passed its size cap; left to the browser tiers",
                host,
                key=host,
            )
        except ImportError:
            # curl_cffi not installed — skip Tier 1 (scrapling without [fetchers])
            logger.debug(f"Tier 1 unavailable (curl_cffi not installed), using Tier 2 for {url}")
        except Exception as e:
            logger.debug(f"Tier 1 failed for {url}: {e}, escalating to Tier 2")

        # --- Tier 2: Dynamic browser fetch ---
        stealth_reason: Optional[Literal["cloudflare", "blocked"]] = None
        try:
            page, html_body, status = await self._tier2_fetch(url)

            if status == 429:
                logger.debug(f"Tier 2 rate limited for {url}")
                return CrawlOutput(
                    title="",
                    html="",
                    markdown="",
                    status=status,
                    failure_kind="rate_limited",
                )
            stealth_reason = _needs_stealth(html_body, status)
            if stealth_reason is None:
                title = _extract_title(page)
                markdown = await asyncio.to_thread(_html_to_markdown, html_body)
                logger.debug(f"Tier 2 (dynamic) succeeded for {url}")
                return CrawlOutput(
                    title=title, html=html_body, markdown=markdown, status=status
                )
            logger.debug(
                f"Tier 2 blocked ({stealth_reason}) for {url}, escalating to Tier 3"
            )
        except EgressBlockedError:
            # A redirect to a non-public address, which Tier 3 would follow too.
            raise
        except Exception as e:
            logger.debug(f"Tier 2 failed for {url}: {e}, escalating to Tier 3")

        # --- Tier 3: Stealth fetch ---
        # Run CF solver only when Tier 2 actually saw a Cloudflare challenge.
        # On bare 401/403 (stealth_reason == "blocked"), the solver would just
        # log "No Cloudflare challenge found" — wasteful and noisy.
        solve_cloudflare = stealth_reason == "cloudflare"
        try:
            page, html_body, status = await self._tier3_fetch(
                url, solve_cloudflare=solve_cloudflare
            )
            tier3_reason = _needs_stealth(html_body, status)
            if tier3_reason is None:
                title = _extract_title(page)
                markdown = await asyncio.to_thread(_html_to_markdown, html_body)
                logger.debug(f"Tier 3 (stealth) completed for {url} (status={status})")
                return CrawlOutput(
                    title=title, html=html_body, markdown=markdown, status=status
                )
            # Still blocked after stealth tier.
            logger.debug(f"Tier 3 still blocked for {url} (status={status})")
            failure_kind = "blocked" if tier3_reason == "blocked" else "stealth_failed"
            return CrawlOutput(
                title="",
                html="",
                markdown="",
                status=status,
                failure_kind=failure_kind,
            )
        except Exception:
            # Re-raise so SafeCrawlerWrapper._classify_exception can distinguish
            # host-specific errors (DNS, connection refused) from genuinely
            # cross-cutting infra failures (browser crash). Blanket-classifying
            # as "infra_error" here would trip the global breaker on a few bad
            # hostnames and starve all crawls — the exact bug this PR set out
            # to fix.
            logger.debug(f"Tier 3 failed for {url}", exc_info=True)
            raise

    async def _tier1_fetch(self, url: str):
        """HTTP-only fetch via curl_cffi. Bounded by _http_sem; releases on return.

        Raises ``EgressBlockedError`` when the URL or any redirect it leads to
        names a non-public address, ``EgressResolutionError`` when a host on
        the way resolves to nothing, ``ConnectionRefusedError`` when one
        refuses the connection.
        """
        async with self._http_sem:
            # Checked here too, though the proxy checks every hop, so a URL
            # refused outright costs no engine and reads as a refusal.
            try:
                await pin_public_url(url, require_https=False)
            except EgressBlockedError as e:
                if not isinstance(e, EgressResolutionError):
                    refused(
                        logger, "egress.destination", "crawler refused a URL: %s", e, key=fetch_host(url)
                    )
                raise
            async with egress_proxy() as proxy:
                # curl reports a CONNECT the proxy answered with an error as a
                # tunnel failure naming only the status, and a plain-http hop
                # comes back as the proxy's own 403 or 502 page, so a fetch
                # that fell short raises why the proxy stopped it, if it did.
                try:
                    page, html_body, status = await fetch_fast(
                        url, timeout_s=_TIER1_TIMEOUT_MS / 1000, proxy=proxy.url
                    )
                except Exception:
                    if proxy.failure is not None:
                        raise proxy.failure from None
                    raise
                if proxy.failure is not None and await asyncio.to_thread(
                    _needs_browser, html_body, status
                ):
                    raise proxy.failure from None
                return page, html_body, status

    async def _tier2_fetch(self, url: str):
        """Raises ``EgressBlockedError`` when the page was not fetched and the
        proxy refused an address: a redirect to a non-public one."""
        async with self._browser_sem, egress_proxy() as proxy:
            session = make_session(
                "browser",
                timeout_ms=self.timeout,
                disable_resources=self.disable_resources,
                network_idle=self.network_idle,
                proxy=proxy.url,
            )
            return await self._fetch_through(proxy, session, url)

    async def _tier3_fetch(self, url: str, *, solve_cloudflare: bool):
        """Stealth fetch with optional CF solver. Caller decides based on Tier 2's
        observation — invoking the solver against a non-CF page is wasted work.
        Raises as ``_tier2_fetch`` does."""
        async with self._browser_sem, egress_proxy() as proxy:
            session = make_session(
                "stealth",
                timeout_ms=self.timeout,
                network_idle=self.network_idle,
                proxy=proxy.url,
            )
            return await self._fetch_through(
                proxy, session, url, solve_cloudflare=solve_cloudflare
            )

    async def _fetch_through(self, proxy, session, url: str, **fetch_kwargs):
        """A browser fetch behind ``proxy``, raising the proxy's refusal when the
        page fell short: a browser shows a refused plain-http hop as the
        proxy's own 403, which would otherwise read as the site blocking
        scrapers. A subresource the proxy refused leaves a page that loaded as
        it was, a 403 or challenge the site served included, so that page
        still escalates as it would have."""
        try:
            page, html_body, status = await self._fetch_with_session(
                session, url, **fetch_kwargs
            )
        except Exception:
            if proxy.refusal is not None:
                raise proxy.refusal from None
            raise
        if (
            proxy.refusal is not None
            and _needs_stealth(html_body, status) is not None
            and _not_the_sites_page(page, html_body)
        ):
            raise proxy.refusal from None
        return page, html_body, status

    async def _fetch_with_session(self, session, url: str, **fetch_kwargs):
        """Shared cancel-safe session fetch with this module's logger attached."""
        return await fetch_with_session(
            session, url, on_close_error=_log_close_failure, **fetch_kwargs
        )

    async def shutdown(self) -> None:
        """No persistent resources to clean up (sessions are per-fetch)."""
        pass
