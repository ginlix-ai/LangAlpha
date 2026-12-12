"""
Sitemap fetching and summarization for web_fetch.

Discovers sitemap URLs via robots.txt and well-known paths, parses sitemap XML,
and produces a grouped summary for LLM context injection.

A sitemap is whatever the site serves, so every read is bounded: it goes
through ``fetch_capped`` (public addresses only, each redirect checked, the
body cut off at a cap), a gzipped sitemap is inflated only up to that same
cap, and the XML is read by expat with any DTD refused, so a document can
declare no entity to expand. A sitemap index is followed only so far: its
first ``_MAX_INDEX_CHILDREN`` children, ``_MAX_DEPTH`` levels down, and
``_MAX_READS`` reads in all.
"""

import asyncio
import logging
import zlib
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import urlparse
from xml.parsers import expat

import httpx

from src.utils.guarded_fetch import (
    OverCap,
    UnexpectedEncoding,
    UnexpectedStatus,
    fetch_capped,
    fetch_host,
)
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

# Some sites refuse a library's default User-Agent (403, 429).
_USER_AGENT = (
    "Mozilla/5.0 (compatible; SitemapFetcher/1.0; "
    "+https://github.com/ginlix-ai/langalpha)"
)

# robots.txt past 500 KiB is ignored by the major crawlers too.
_ROBOTS_CAP = 512 * 1024
# The protocol's own limit for one sitemap, uncompressed, is 50 MB; the summary
# needs its first hundred or so URLs.
_SITEMAP_CAP = 10 * 1024 * 1024
_MAX_ROBOTS_SITEMAPS = 5
_MAX_INDEX_CHILDREN = 10
_MAX_DEPTH = 2
_MAX_READS = 20
# The protocol's limit on URLs in one sitemap.
_MAX_LOCS = 50_000
_GZIP_MAGIC = b"\x1f\x8b"
# Members of one gzipped sitemap read: a tool writes one, and a few joined
# files are as many as a sitemap is made of.
_MAX_GZIP_MEMBERS = 8
# Short against the walk's own deadline, so a host that never answers on
# HTTPS still leaves time to try HTTP.
_CONNECT_TIMEOUT = 5.0


@dataclass
class _Walk:
    """What one walk has collected, and how much more it may collect and read."""

    max_urls: int
    urls: list[str] = field(default_factory=list)
    #: ``urls`` as a set, so a sitemap of many URLs costs one lookup each.
    seen: set[str] = field(default_factory=set)
    reads_left: int = _MAX_READS

    @property
    def full(self) -> bool:
        return len(self.urls) >= self.max_urls

    def take_read(self) -> bool:
        self.reads_left -= 1
        return self.reads_left >= 0


async def _read(url: str, cap: int, walk: _Walk) -> bytes | None:
    """The body at ``url``, or None when it is not a plain 200 within ``cap``
    or the walk has no reads left."""
    if not walk.take_read():
        return None
    try:
        return await fetch_capped(
            url, lambda _body: cap, user_agent=_USER_AGENT, connect_timeout=_CONNECT_TIMEOUT
        )
    except (UnexpectedStatus, UnexpectedEncoding, OverCap, httpx.HTTPError, httpx.InvalidURL) as e:
        logger.debug(f"Sitemap read skipped for {url}: {e!r}")
        return None


async def _find_sitemap_url(domain: str, walk: _Walk) -> list[str]:
    """Sitemap URLs from robots.txt, else the well-known paths to try."""
    for scheme in ("https", "http"):
        body = await _read(f"{scheme}://{domain}/robots.txt", _ROBOTS_CAP, walk)
        if body is None:
            continue
        sitemap_urls: list[str] = []
        for line in body.decode("utf-8", errors="replace").splitlines():
            if line.lower().startswith("sitemap:"):
                url = line.split(":", 1)[1].strip()
                if url:
                    sitemap_urls.append(url)
                if len(sitemap_urls) >= _MAX_ROBOTS_SITEMAPS:
                    break
        if sitemap_urls:
            return sitemap_urls

    return [
        f"{scheme}://{domain}{path}"
        for scheme in ("https", "http")
        for path in ("/sitemap.xml", "/sitemap_index.xml")
    ]


def _inflated(body: bytes) -> bytes:
    """``body``, gunzipped if it is gzip, never past ``_SITEMAP_CAP``: a few
    kilobytes of gzip can inflate to gigabytes. Members sent back to back are
    read in turn, at most ``_MAX_GZIP_MEMBERS`` of them, under the one cap:
    each member's remainder is a copy of the rest of the body."""
    if not body.startswith(_GZIP_MAGIC):
        return body
    out: list[bytes] = []
    size = 0
    rest = body
    for _ in range(_MAX_GZIP_MEMBERS):
        inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out.append(inflater.decompress(rest, _SITEMAP_CAP + 1 - size))
        size += len(out[-1])
        if size > _SITEMAP_CAP or inflater.unconsumed_tail:
            raise ValueError("gzipped sitemap inflates past the cap")
        rest = inflater.unused_data
        if not rest.startswith(_GZIP_MAGIC):
            return b"".join(out)
    raise ValueError(f"gzipped sitemap has more than {_MAX_GZIP_MEMBERS} members")


def _sitemap_locs(data: bytes) -> tuple[bool, list[str]]:
    """Whether ``data`` is a sitemap index, and its ``<loc>`` URLs: an index's
    ``<sitemap>`` entries or a sitemap's ``<url>`` entries, in any namespace.

    Raises ValueError for a document with a DTD, and ``expat.ExpatError`` for
    one that is not well-formed (an entity it never declared included).
    """
    parser = expat.ParserCreate(namespace_separator=" ")
    stack: list[str] = []
    text: list[str] = []
    locs: list[str] = []
    root: list[str] = []

    def refuse(*_args) -> None:
        raise ValueError("sitemap declares a DTD")

    def start(name: str, _attrs) -> None:
        local = name.rsplit(" ", 1)[-1].lower()
        if not stack:
            root.append(local)
        stack.append(local)
        if local == "loc":
            text.clear()

    def end(_name: str) -> None:
        local = stack.pop()
        if local == "loc" and stack and stack[-1] in ("url", "sitemap") and len(locs) < _MAX_LOCS:
            loc = "".join(text).strip()
            if loc:
                locs.append(loc)

    def characters(chunk: str) -> None:
        if stack and stack[-1] == "loc":
            text.append(chunk)

    parser.StartDoctypeDeclHandler = refuse
    parser.EntityDeclHandler = refuse
    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.CharacterDataHandler = characters
    parser.Parse(data, True)
    return bool(root) and "sitemapindex" in root[0], locs


async def _parse_sitemap(url: str, walk: _Walk, max_depth: int = _MAX_DEPTH) -> None:
    """
    Fetch and parse a sitemap XML, collecting <loc> URLs.

    Handles both regular sitemaps and sitemap indexes (recursive, up to
    ``max_depth`` levels and ``_MAX_INDEX_CHILDREN`` children an index).
    Stops collecting once the walk is full.
    """
    if walk.full or max_depth <= 0:
        return

    body = await _read(url, _SITEMAP_CAP, walk)
    if body is None:
        return
    try:
        is_index, locs = _sitemap_locs(_inflated(body))
    except (ValueError, expat.ExpatError, zlib.error) as e:
        if isinstance(e, ValueError):
            # A DTD, or gzip that inflates past the cap or joins too many
            # members: refused, not malformed.
            host = fetch_host(url)
            refused(logger, "sitemap.refused", "skipped a sitemap on %r: %s", host, e, key=host)
        else:
            logger.debug(f"Failed to parse sitemap XML from {url}: {e}")
        return

    if is_index:
        # Fetch sub-sitemaps sequentially to avoid orphaned tasks
        for sub_url in locs[:_MAX_INDEX_CHILDREN]:
            if walk.full:
                break
            await _parse_sitemap(sub_url, walk, max_depth - 1)
        return
    for loc in locs:
        if walk.full:
            break
        if loc not in walk.seen:
            walk.seen.add(loc)
            walk.urls.append(loc)


async def fetch_sitemap_urls(domain: str, max_urls: int = 100, timeout: float = 10.0) -> list[dict]:
    """
    Fetch sitemap URLs for a domain.

    Args:
        domain: Domain to fetch sitemap from (e.g., "example.com")
        max_urls: Maximum number of URLs to return
        timeout: Timeout in seconds for the entire operation (default: 10s)

    Returns:
        List of dicts with "url" key.
        Returns empty list if sitemap unavailable, and the URLs collected so
        far if it times out.
    """
    walk = _Walk(max_urls)
    try:
        async with asyncio.timeout(timeout):
            for sitemap_url in await _find_sitemap_url(domain, walk):
                if walk.full:
                    break
                await _parse_sitemap(sitemap_url, walk)
    except (httpx.TimeoutException, TimeoutError):
        logger.debug(f"Sitemap fetch timed out for {domain} (>{timeout}s)")
    except Exception as e:
        logger.debug(f"Sitemap fetch failed for {domain}: {e}")
        return []

    logger.debug(f"Fetched {len(walk.urls)} URLs from sitemap for {domain}")
    return [{"url": u} for u in walk.urls]


def summarize_sitemap(urls: list[dict], max_examples: int = 3) -> str:
    """
    Create high-level summary of sitemap URLs grouped by path prefix.

    Groups URLs by their first path segment and shows representative
    examples with titles if available.

    Args:
        urls: List of dicts with "url" key and optional "title"/"head_data"
        max_examples: Maximum example URLs per path prefix

    Returns:
        Formatted string summary of site structure
    """
    if not urls:
        return ""

    # Group by first path segment
    groups = defaultdict(list)
    for item in urls:
        url = item.get("url", "")
        if not url:
            continue
        path = urlparse(url).path
        # Extract first path segment as prefix
        segments = path.strip("/").split("/")
        prefix = "/" + segments[0] if segments and segments[0] else "/"
        groups[prefix].append(item)

    if not groups:
        return ""

    # Format summary, sorted by count descending
    lines = []
    for prefix, items in sorted(groups.items(), key=lambda x: -len(x[1])):
        examples = items[:max_examples]
        example_strs = []
        for e in examples:
            url_str = e.get("url", "")
            # Try to get title from head_data or direct title field
            title = ""
            if e.get("head_data") and e["head_data"].get("title"):
                title = e["head_data"]["title"][:40]
            elif e.get("title"):
                title = e["title"][:40]

            if title:
                example_strs.append(f"{url_str} ({title})")
            else:
                example_strs.append(url_str)

        lines.append(f"- {prefix} ({len(items)} pages): {', '.join(example_strs)}")

    return "\n".join(lines)


async def get_sitemap_summary(
    url: str,
    max_urls: Optional[int] = None,
    max_examples: Optional[int] = None,
) -> str:
    """
    Get sitemap summary for a URL's domain.

    Fetches sitemap and creates a high-level summary suitable for
    injection into LLM context.

    Args:
        url: Any URL from the target domain
        max_urls: Maximum URLs to fetch (default from config or 100)
        max_examples: Max examples per prefix (default from config or 3)

    Returns:
        Formatted sitemap summary, or empty string if unavailable
    """
    from src.config.tool_settings import (
        is_sitemap_enabled,
        get_sitemap_max_urls,
        get_sitemap_max_examples,
        get_sitemap_timeout,
    )

    # Check if sitemap is enabled
    if not is_sitemap_enabled():
        return ""

    # Skip sitemap fetch if crawler circuit breaker is open
    # This reduces load when the crawler is having issues
    try:
        from .safe_wrapper import get_safe_crawler_sync
        safe_crawler = get_safe_crawler_sync()
        if not safe_crawler.is_healthy():
            logger.debug("Skipping sitemap fetch - crawler circuit is open")
            return ""
    except Exception:
        pass  # Continue if safe_wrapper not available

    if max_urls is None:
        max_urls = get_sitemap_max_urls()
    if max_examples is None:
        max_examples = get_sitemap_max_examples()

    try:
        domain = urlparse(url).netloc
        if not domain:
            return ""

        # Fetch sitemap URLs
        urls = await fetch_sitemap_urls(domain, max_urls, timeout=get_sitemap_timeout())
        if not urls:
            return ""

        # Generate summary
        summary = summarize_sitemap(urls, max_examples)
        if summary:
            logger.debug(f"Generated sitemap summary for {domain} ({len(urls)} URLs)")
        return summary

    except Exception as e:
        logger.debug(f"Sitemap summary failed for {url}: {e}")
        return ""
