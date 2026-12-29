"""Site crawl tools: WebCrawl (dump-first async crawl) and WebMap (URL discovery).

Only the agent has them: the tools are built per-session bound to its filesystem
backend so crawled pages dump into the sandbox workspace instead of the
context window. Crawl bills per delivered page (the manifest level's ``credits``)
through the dynamic tool tracker as pages arrive — a cancelled crawl bills
only what was delivered. Tier gating happens at resolve time (server) via the
crawl capability's ``min_tier``.
"""

import asyncio
import json
import logging
import os
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse


from harness.agent.tools.turn_tool import turn_tool
from src.config.tool_settings import get_crawl_provider
from src.observability import stamp_run, stamp_tool_provider
from src.utils.tracking.tool_usage import get_tool_tracker
from src.tools.web.providers._shared import mark_web_outcome
from src.tools.web.manifest import (
    CAPABILITY_CRAWL,
    CAPABILITY_MAP,
    get_capability,
    get_web_provider_spec,
)
from src.tools.web.types import (
    BAD_ARGUMENTS,
    CrawlPage,
    CrawlRequest,
    CrawlState,
    MapRequest,
    WebError,
    WebErrorType,
    WebToolError,
    billed_units,
)

logger = logging.getLogger(__name__)

_MAX_CRAWL_PAGES = 100  # hard billing-exposure cap on `limit`
_MAX_MAP_LINKS = 300
_POLL_INTERVAL = 3.0
_CRAWL_TIMEOUT = 600.0  # wall cap on one crawl job
_MAX_POLL_FAILURES = 3  # consecutive status-poll errors before giving up
_DEFAULT_OUTPUT_DIR = "work/crawl"


def _build_firecrawl_adapter():
    from src.tools.web.providers.firecrawl import FirecrawlCrawlAdapter

    return FirecrawlCrawlAdapter()


_ADAPTER_BUILDERS = {"firecrawl": _build_firecrawl_adapter}


def _out_of_range(limit: int, cap: int, what: str) -> Optional[str]:
    """The refusal for a ``limit`` outside 1..cap. Refused rather than clamped:
    a quietly smaller crawl reads as the whole site."""
    if 1 <= limit <= cap:
        return None
    return f"limit must be 1 to {cap} {what}; {limit} given. Call again with a limit in that range."


def _service_failure(error: WebError) -> str:
    """Why the crawl service refused a call, and what the model can do next.

    The provider's own error body stays out: it is JSON about its API, not
    the model's call. Only a complaint about the caller's arguments is
    quoted, restated under the tool's argument names.
    """
    if error.native_kind == BAD_ARGUMENTS:
        return f"the arguments were rejected ({error.message}). Correct them and call again."
    if error.http_status == 400:
        return (
            "the crawl service refused the request as invalid. Check url and any path "
            "patterns, then call again; if it is refused again, tell the user."
        )
    if error.type is WebErrorType.FORBIDDEN and error.http_status == 401:
        return (
            "the crawl service rejected this deployment's API key. Retrying will not help; "
            "tell the user crawling is unavailable until the key is fixed."
        )
    if error.type is WebErrorType.FORBIDDEN:
        return (
            "the crawl service does not crawl this site. Retrying will not help; "
            "WebFetch the pages you need instead."
        )
    if error.type is WebErrorType.BUDGET_EXCEEDED:
        return (
            "the crawl service's account is out of credits. Retrying will not help; "
            "tell the user crawling is unavailable until it is topped up."
        )
    if error.type is WebErrorType.RATE_LIMITED:
        return "the crawl service is rate-limiting requests. Wait a minute, then call again."
    if error.type is WebErrorType.TIMEOUT:
        return (
            "the crawl service did not answer in time. Call again once; if it fails again, "
            "WebFetch the pages you need."
        )
    return (
        "the crawl service failed on its side. Call again in a minute; if it fails again, "
        "WebFetch the pages you need."
    )


def _cannot_write(backend: Any, path: str) -> bool:
    """Whether no write could land at ``path``. The sandbox check sees only
    containment, so a mounted route (transcripts, a read-only Drive) answers
    for its own paths."""
    if backend.filesystem_config.enable_path_validation and not backend.validate_path(path):
        return True
    route_for = getattr(backend, "route_for", None)
    write_refusal = getattr(backend, "write_refusal", None)
    try:
        if write_refusal is not None and write_refusal(path):
            return True
        route = route_for(path) if route_for else None
    except ValueError:  # a `..` across a mount, which every write refuses too
        return True
    if route is None:
        return False
    if getattr(route, "refuses_writes", False):
        return True
    is_writable = getattr(route, "is_writable", None)
    return is_writable is not None and not is_writable(backend.normalize_path(path))


def _host_dirname(url: str) -> str:
    netloc = urlparse(url).netloc or "site"
    return re.sub(r"[^A-Za-z0-9.-]+", "_", netloc)


def _page_filename(page_url: str, used: set) -> str:
    """Stable, collision-free .md filename for one crawled page URL."""
    path = urlparse(page_url).path.strip("/")
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", path).strip("-.")[:120] or "index"
    name = f"{slug}.md"
    n = 2
    while name in used:
        name = f"{slug}-{n}.md"
        n += 1
    used.add(name)
    return name


async def _write_workspace_file(backend: Any, rel_path: str, content: str) -> Optional[str]:
    """Write through the agent filesystem backend; returns an error string on failure."""
    normalized = backend.normalize_path(rel_path)
    if backend.filesystem_config.enable_path_validation and not backend.validate_path(rel_path):
        return f"Access denied: {rel_path} is not in allowed directories"
    ok = await backend.awrite_text(normalized, content)
    return None if ok else f"Failed to write {rel_path}"


async def _dump_pages(
    backend: Any,
    pages: List[CrawlPage],
    dest_dir: str,
    used_names: set,
    index_entries: List[Dict[str, Any]],
) -> int:
    """Write one .md file per ok page (writes run concurrently) and append
    every page's index entry (failures included). Returns the pages dumped."""
    # Filenames are assigned sequentially — they share the collision set.
    named = {i: _page_filename(p.url, used_names) for i, p in enumerate(pages) if p.ok}
    # A poll window can deliver up to the crawl limit at once; don't slam the
    # sandbox filesystem with 100 concurrent writes.
    write_sem = asyncio.Semaphore(8)

    async def _write(page: CrawlPage, fname: str) -> Optional[str]:
        header = f"# {page.title or page.url}\n\nSource: {page.url}\n\n---\n\n"
        async with write_sem:
            return await _write_workspace_file(
                backend, f"{dest_dir}/{fname}", header + (page.markdown or "")
            )

    results = await asyncio.gather(
        *(_write(pages[i], f) for i, f in named.items()), return_exceptions=True
    )
    errs: Dict[int, Optional[str]] = {}
    for i, r in zip(named, results):
        if isinstance(r, asyncio.CancelledError):
            raise r
        if isinstance(r, BaseException):
            logger.warning("WebCrawl could not write %s: %r", pages[i].url, r)
            r = "Could not write the page's file to the workspace"
        errs[i] = r
    new_ok = 0
    for i, page in enumerate(pages):
        if not page.ok:
            index_entries.append({"url": page.url, "error": str(page.error)})
        elif errs[i] is None:
            new_ok += 1
            index_entries.append({"url": page.url, "title": page.title, "file": named[i]})
        else:
            index_entries.append({"url": page.url, "error": errs[i]})
    return new_ok


def create_crawl_tools(filesystem_backend: Any) -> List[Any]:
    """Build WebCrawl + WebMap bound to ``filesystem_backend``.

    Returns [] when the configured provider has no crawl capability, no
    adapter, or its API key is unset — deployments without a key never
    register the tools.
    """
    provider = get_crawl_provider()
    cap = get_capability(provider, CAPABILITY_CRAWL)
    spec = get_web_provider_spec(provider)
    builder = _ADAPTER_BUILDERS.get(provider)
    if cap is None or spec is None or builder is None:
        logger.warning(f"Crawl provider {provider!r} has no crawl capability/adapter; skipping")
        return []
    if spec.env_key and not os.getenv(spec.env_key):
        logger.debug(f"Crawl provider {provider!r} key {spec.env_key} unset; skipping tools")
        return []

    adapter = builder()
    level = cap.default_level_spec
    crawl_tracking = cap.tracking_key(level)
    map_cap = get_capability(provider, CAPABILITY_MAP)
    map_tracking = map_cap.tracking_key(map_cap.default_level_spec) if map_cap else None

    @turn_tool("WebCrawl", response_format="content_and_artifact")
    async def web_crawl(
        url: str,
        limit: int = 25,
        query: Optional[str] = None,
        include_paths: Optional[List[str]] = None,
        exclude_paths: Optional[List[str]] = None,
        max_depth: Optional[int] = None,
        output_dir: Optional[str] = None,
    ) -> Tuple[str, Dict[str, Any]]:
        """Crawl a website and dump each page as markdown into the workspace.

        Starts an asynchronous crawl at ``url`` and follows internal links up
        to ``limit`` pages. Scope a site with WebMap first, and prefer WebFetch
        when you already know the handful of URLs you need. Crawling bills per
        delivered page, so keep ``limit`` tight and focus the crawl with
        include_paths/exclude_paths.

        Args:
            url: Starting URL; the crawl stays within its site.
            limit: Hard page cap (default 25, max 100).
            query: Natural-language steer for what the crawl should focus on.
            include_paths: URL-pathname regex patterns to include (e.g. ["^/docs/.*"]).
            exclude_paths: URL-pathname regex patterns to exclude.
            max_depth: Max link-discovery depth from the start URL.
            output_dir: Where to dump, relative to your workspace folder; pages
                land in <output_dir>/<host>/. Defaults to work/crawl. Pass your
                task's work dir (e.g. work/<task>/crawl) when running a task
                workflow.

        Returns:
            A page count and the paths it wrote, never page content: one .md
            file per page plus an index.jsonl manifest.

        Glob the directory and Read the pages you need. Never re-crawl what
        you already dumped.
        """
        stamp_run(crawl_provider=provider)
        stamp_tool_provider(provider)
        refusal = _out_of_range(limit, _MAX_CRAWL_PAGES, "pages")
        if refusal:
            return refusal, {"type": "site_crawl", "url": url, "error": "limit"}
        base_dir = (output_dir or _DEFAULT_OUTPUT_DIR).rstrip("/")
        dest_dir = f"{base_dir}/{_host_dirname(url)}"
        index_path = f"{dest_dir}/index.jsonl"
        # Checked before the crawl starts: every page it delivers is billed,
        # and none could be written here.
        if _cannot_write(filesystem_backend, index_path):
            return (
                f"output_dir {base_dir} is not a folder you can write to. Pass a folder in "
                "your workspace such as work/<task>/crawl, or leave it out for work/crawl.",
                {"type": "site_crawl", "url": url, "error": "output_dir"},
            )

        req = CrawlRequest(
            url=url,
            limit=limit,
            max_depth=max_depth,
            include_paths=include_paths,
            exclude_paths=exclude_paths,
            query=query,
        )
        try:
            job = await adapter.start_crawl(req, dict(level.native_params))
        except WebToolError as e:
            # Starting only queues the job; its one read of the site (robots.txt)
            # is capped far below our timeout, so a timeout here is the provider's.
            mark_web_outcome(e, provider_side=e.error.type is WebErrorType.TIMEOUT)
            return (
                f"Crawl not started: {_service_failure(e.error)}",
                {"type": "site_crawl", "url": url, "error": e.error.type.value},
            )

        index_entries: List[Dict[str, Any]] = []
        used_names: set = set()
        ok_pages = 0
        skip = 0
        state = CrawlState.RUNNING
        note = ""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _CRAWL_TIMEOUT
        poll_failures = 0

        try:
            while True:
                await asyncio.sleep(_POLL_INTERVAL)
                try:
                    status = await adapter.crawl_status(job.id, skip=skip)
                    poll_failures = 0
                except WebToolError as e:
                    poll_failures += 1
                    if poll_failures >= _MAX_POLL_FAILURES:
                        # The status endpoint never touches the site, so a
                        # failing poll is the provider's whatever its kind.
                        mark_web_outcome(e, provider_side=True)
                        await adapter.cancel_crawl(job.id)
                        state = CrawlState.CANCELLED
                        note = (
                            "the crawl service stopped answering, so the crawl was cancelled. "
                            "Call again later, or WebFetch the pages you still need"
                        )
                        break
                    continue

                skip += len(status.pages)
                prev_entries = len(index_entries)
                new_ok = await _dump_pages(
                    filesystem_backend, status.pages, dest_dir, used_names, index_entries
                )
                if len(index_entries) > prev_entries:
                    await _write_workspace_file(
                        filesystem_backend,
                        index_path,
                        "\n".join(json.dumps(e, ensure_ascii=False) for e in index_entries) + "\n",
                    )
                ok_pages += new_ok
                # Meter the pages Firecrawl delivered (and billed us for) as they
                # arrive, so a cancelled crawl still bills exactly what was
                # delivered — and a failed local write never yields a free page.
                # A 404 or empty page is billed too, though it is not kept.
                billed = billed_units(status.pages)
                if billed:
                    tracker = get_tool_tracker()
                    if tracker:
                        tracker.record_usage(crawl_tracking, count=billed)

                if status.state.terminal:
                    state = status.state
                    if state is not CrawlState.COMPLETED:
                        # The job's reason is a sentence about the crawl (a
                        # robots.txt refusal, an unsupported site), which
                        # decides whether calling again can work.
                        reason = (status.error.message if status.error else "").strip()
                        if reason:
                            note = (
                                f"the crawl service reports the crawl {state.value} "
                                f"({reason[:200]}). Call again only if that reason can "
                                "change; otherwise WebFetch the pages you still need"
                            )
                        else:
                            note = (
                                f"the crawl service reports the crawl {state.value}. "
                                "Call again later, or WebFetch the pages you still need"
                            )
                    # This loop never polls a job it cancelled, so a cancelled
                    # one was stopped on the provider's side, as a failed one is.
                    if state is not CrawlState.COMPLETED:
                        mark_web_outcome(
                            status.error
                            or WebError(
                                type=WebErrorType.PROVIDER_ERROR,
                                message=f"Crawl job {state.value}",
                            )
                        )
                    break
                if loop.time() >= deadline:
                    await adapter.cancel_crawl(job.id)
                    state = CrawlState.CANCELLED
                    note = (
                        f"it ran into the {int(_CRAWL_TIMEOUT)}s time cap. Narrow it with "
                        "include_paths or a lower limit so it finishes in time"
                    )
                    # A site too big or slow to crawl in time, as a slow page
                    # is for WebFetch.
                    mark_web_outcome(
                        WebError(type=WebErrorType.TIMEOUT, message="Crawl time cap reached")
                    )
                    break
        except asyncio.CancelledError:
            # Turn was cancelled — don't leave the provider job running.
            await adapter.cancel_crawl(job.id)
            raise
        except Exception as e:
            # Any other mid-crawl error (bad status body, sandbox write failure):
            # cancel the paid remote job rather than leak it, and return what we
            # dumped so far instead of raising an unhandled tool exception.
            logger.error("WebCrawl %s aborted: %r", job.id, e)
            mark_web_outcome(e, provider_side=True)
            await adapter.cancel_crawl(job.id)
            state = CrawlState.CANCELLED
            note = (
                "an internal error stopped it. Call again; if it fails again, "
                "WebFetch the pages you need"
            )

        failures = len(index_entries) - ok_pages
        if state is CrawlState.COMPLETED:
            lines = [f"Crawled {ok_pages} page(s) from {url} into {dest_dir}/."]
        else:
            lines = [
                f"The crawl stopped early: {note}.",
                f"Saved {ok_pages} page(s) from {url} into {dest_dir}/ before it stopped.",
            ]
        if state is CrawlState.COMPLETED and not index_entries:
            lines = [
                f"The crawl finished and found no pages at {url}. Check the URL, or "
                "WebFetch it to see what the page returns."
            ]
        elif state is CrawlState.COMPLETED and len(index_entries) >= limit:
            lines.append(
                f"It stopped at your limit of {limit} pages, so the site may have more: "
                f"raise limit (up to {_MAX_CRAWL_PAGES}) or narrow it with include_paths."
            )
        if failures:
            lines.append(f"{failures} page(s) failed; their errors are in {index_path}.")
        if ok_pages:
            lines.append(
                f"Manifest: {index_path}. Use Glob('{dest_dir}/*.md') and Read to work "
                f"through the pages."
            )
        artifact = {
            "type": "site_crawl",
            "url": url,
            "state": state.value,
            "pages": ok_pages,
            "failures": failures,
            "dir": dest_dir,
            "index": index_path,
            "files": [e["file"] for e in index_entries if "file" in e][:50],
        }
        return "\n".join(lines), artifact

    @turn_tool("WebMap", response_format="content_and_artifact")
    async def web_map(url: str, query: Optional[str] = None, limit: int = 100) -> Tuple[str, Dict[str, Any]]:
        """Discover the URLs of a website without crawling it.

        Fast and cheap — use it to scope a site before deciding which pages to
        WebFetch or whether a WebCrawl is worth it.

        Args:
            url: Site to map.
            query: Optional relevance filter for the returned links.
            limit: Max links to return (default 100, max 300).

        Returns:
            URLs with page titles where the site supplies them, ranked by
            ``query`` when given. No page content is fetched.
        """
        stamp_run(map_provider=provider)
        stamp_tool_provider(provider)
        refusal = _out_of_range(limit, _MAX_MAP_LINKS, "links")
        if refusal:
            return refusal, {"type": "site_map", "url": url, "error": "limit"}
        try:
            links = await adapter.map_site(MapRequest(url=url, query=query, limit=limit), {})
        except WebToolError as e:
            mark_web_outcome(e)
            return (
                f"Site map failed: {_service_failure(e.error)}",
                {"type": "site_map", "url": url, "error": e.error.type.value},
            )
        # Metered once the provider answered, so a refused or failed call
        # bills nothing: a map costs one flat unit, whatever it found.
        tracker = get_tool_tracker()
        if tracker:
            tracker.record_usage(map_tracking, count=1)

        if not links:
            return f"No URLs discovered for {url}.", {"type": "site_map", "url": url, "links": []}
        lines = []
        for info in links:
            desc = f" — {info.title}" if info.title else ""
            lines.append(f"- {info.url}{desc}")
        artifact = {
            "type": "site_map",
            "url": url,
            "links": [
                {"url": i.url, "title": i.title, "description": i.description} for i in links
            ],
        }
        head = f"Discovered {len(links)} URL(s) for {url}"
        if len(links) >= limit:
            # The provider stops at the limit, so a full page is a cut list.
            head += (
                f", stopping at your limit of {limit}; the site may have more. Raise limit "
                f"(up to {_MAX_MAP_LINKS}) or pass a query to rank the ones you need first"
            )
        return f"{head}:\n" + "\n".join(lines), artifact

    tools: List[Any] = [web_crawl]
    if map_cap is not None:
        tools.append(web_map)
    else:
        # Capability-driven: a provider without a manifest map capability
        # simply doesn't offer WebMap (never ship an unmetered tool).
        logger.info(f"Crawl provider {provider!r} has no map capability; WebMap not registered")
    return tools
