"""Tests for the site-crawl layer: FirecrawlCrawlAdapter mapping and the
WebCrawl/WebMap tools (dump-first writes, per-page metering, cancellation).

Provider calls are stubbed at the API-wrapper boundary; fixtures use neutral
placeholder URLs and content per house rule.
"""

import asyncio
import json
from types import SimpleNamespace

import httpx
import pytest
from langsmith.run_helpers import tracing_context
from langsmith.run_trees import RunTree

import src.tools.web.crawl as crawl_mod
from src.utils.tracking.tool_usage import set_tool_tracker, start_tool_tracking
from src.tools.web.types import (
    BAD_ARGUMENTS,
    CrawlJob,
    CrawlPage,
    CrawlRequest,
    CrawlState,
    CrawlStatus,
    MapRequest,
    UrlInfo,
    WebError,
    WebErrorType,
    WebToolError,
)

SITE = "https://docs.site.example"
PAGE_A = f"{SITE}/guide/intro"
PAGE_B = f"{SITE}/guide/setup"


# ---------------------------------------------------------------------------
# FirecrawlCrawlAdapter — payload mapping, pagination, error taxonomy
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestFirecrawlCrawlAdapter:
    def _adapter(self, monkeypatch):
        from src.tools.web.providers import firecrawl

        monkeypatch.setenv("FIRECRAWL_API_KEY", "test-key")
        return firecrawl, firecrawl.FirecrawlCrawlAdapter()

    async def test_start_crawl_maps_request(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)
        captured = {}

        async def fake_start(self, payload):
            captured.update(payload)
            return {"success": True, "id": "job-123"}

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "start_crawl", fake_start)
        req = CrawlRequest(
            url=SITE,
            limit=10,
            max_depth=2,
            include_paths=["^/guide/.*"],
            query="setup docs",
        )
        job = await adapter.start_crawl(req, {})

        assert job == CrawlJob(id="job-123", provider="firecrawl")
        assert captured["url"] == SITE
        assert captured["limit"] == 10
        assert captured["maxDiscoveryDepth"] == 2
        assert captured["includePaths"] == ["^/guide/.*"]
        assert captured["prompt"] == "setup docs"
        assert captured["scrapeOptions"]["formats"] == [{"type": "markdown"}]

    async def test_start_crawl_failure_raises(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)

        async def fake_start(self, payload):
            return {"success": False, "error": "bad request"}

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "start_crawl", fake_start)
        with pytest.raises(WebToolError, match="bad request"):
            await adapter.start_crawl(CrawlRequest(url=SITE, limit=5), {})

    @pytest.mark.parametrize(
        ("details", "bad_arguments"),
        [
            pytest.param(
                [{"path": ["includePaths"], "message": 'Invalid includePaths pattern "(x"'}],
                'include_paths: Invalid include_paths pattern "(x"',
                id="argument",
            ),
            pytest.param(
                [{"path": ["prompt"], "message": "prompt is too long for a research prompt"}],
                "query: query is too long for a research query",
                id="whole-words-only",
            ),
            pytest.param(
                [{"path": ["scrapeOptions", "formats"], "message": "Invalid format"}],
                None,
                id="our-own-field",
            ),
        ],
    )
    async def test_a_400_naming_the_callers_arguments_is_theirs(
        self, monkeypatch, details, bad_arguments
    ):
        """A complaint about an argument the agent passed is restated under its
        name and is not Firecrawl failing; one about a field only we set is."""
        firecrawl, adapter = self._adapter(monkeypatch)
        body = {"success": False, "code": "BAD_REQUEST", "details": details}

        async def fake_start(self, payload):
            request = httpx.Request("POST", "https://api.firecrawl.example/v2/crawl")
            response = httpx.Response(400, json=body, request=request)
            raise httpx.HTTPStatusError("400", request=request, response=response)

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "start_crawl", fake_start)
        with pytest.raises(WebToolError) as raised:
            await adapter.start_crawl(CrawlRequest(url=SITE, limit=5), {})
        error = raised.value.error
        if bad_arguments:
            assert error.native_kind == BAD_ARGUMENTS and error.message == bad_arguments
            assert not error.provider_side and not error.retryable
        else:
            assert error.native_kind is None and error.provider_side

    async def test_missing_key_raises(self, monkeypatch):
        from src.tools.web.providers.firecrawl import FirecrawlCrawlAdapter

        monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
        with pytest.raises(WebToolError, match="FIRECRAWL_API_KEY"):
            await FirecrawlCrawlAdapter().start_crawl(CrawlRequest(url=SITE, limit=5), {})

    async def test_status_follows_pagination_and_maps_pages(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)
        page_ok = {
            "markdown": "useful content that is long enough",
            "metadata": {"title": "Intro", "url": PAGE_A, "statusCode": 200},
        }
        page_err = {
            "markdown": "",
            "metadata": {"url": PAGE_B, "error": "render timeout"},
        }
        responses = {
            None: {
                "status": "completed",
                "total": 2,
                "completed": 2,
                "creditsUsed": 2,
                "data": [page_ok],
                "next": "https://api.firecrawl.example/v2/crawl/job-123?skip=1",
            },
            "https://api.firecrawl.example/v2/crawl/job-123?skip=1": {
                "data": [page_err],
                "next": None,
            },
        }

        async def fake_status(self, crawl_id, skip=0, page_url=None):
            return responses[page_url]

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "crawl_status", fake_status)
        status = await adapter.crawl_status("job-123")

        assert status.state is CrawlState.COMPLETED
        assert status.total == 2
        ok, err = status.pages
        assert ok.ok and ok.title == "Intro" and "useful content" in ok.markdown
        assert not err.ok and err.error.type == WebErrorType.PROVIDER_ERROR
        assert "render timeout" in err.error.message
        # creditsUsed 2: Firecrawl bills the failed page too.
        assert ok.billed and err.billed

    async def test_status_pagination_hop_capped(self, monkeypatch):
        """A `next` cursor that never clears stops after the hop cap instead
        of pinning the poll loop past the crawl deadline."""
        firecrawl, adapter = self._adapter(monkeypatch)
        calls = {"n": 0}

        async def fake_status(self, crawl_id, skip=0, page_url=None):
            calls["n"] += 1
            return {
                "status": "completed",
                "data": [],
                "next": "https://api.firecrawl.example/v2/crawl/job-123?skip=1",
            }

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "crawl_status", fake_status)
        status = await adapter.crawl_status("job-123")

        assert status.state is CrawlState.COMPLETED
        assert calls["n"] == firecrawl._MAX_STATUS_PAGES + 1

    @staticmethod
    def _item(url):
        return {"markdown": "useful content that is long enough", "metadata": {"url": url}}

    @pytest.mark.parametrize(
        ("base", "cursor"),
        [
            pytest.param(
                "https://fc.example",
                "https://fc.example/v2/crawl/job-123?skip=1",
                id="same-host",
            ),
            pytest.param(
                "https://fc.example",
                "http://firecrawl-api.internal:3002/v2/crawl/job-123?skip=1",
                id="proxied-internal-host",
            ),
            pytest.param(
                "https://gw.example/firecrawl/",
                "http://firecrawl-api.internal:3002/v2/crawl/job-123?skip=1",
                id="proxy-strips-prefix",
            ),
            pytest.param(
                "https://gw.example/firecrawl",
                "https://gw.example/firecrawl/v2/crawl/job-123?skip=1",
                id="prefix-kept",
            ),
        ],
    )
    async def test_a_cursor_is_followed_on_the_configured_origin(self, monkeypatch, base, cursor):
        """Only the cursor's query is used: the request goes to the configured
        base URL whatever host the cursor names, as one behind a proxy does."""
        firecrawl, adapter = self._adapter(monkeypatch)
        monkeypatch.setenv("FIRECRAWL_BASE_URL", base)
        own = base.rstrip("/") + "/v2/crawl/job-123"
        replies = {
            own: {"status": "completed", "data": [self._item(PAGE_A)], "next": cursor},
            f"{own}?skip=1": {"data": [self._item(PAGE_B)], "next": None},
        }
        asked: list[str] = []

        async def fake_request_json(method, url, **kwargs):
            asked.append(url)
            return replies[url]

        monkeypatch.setattr(firecrawl, "request_json", fake_request_json)
        status = await adapter.crawl_status("job-123")
        assert asked == [own, f"{own}?skip=1"]
        assert all(httpx.URL(u).host == httpx.URL(base).host for u in asked)
        assert [p.url for p in status.pages] == [PAGE_A, PAGE_B]
        assert status.state is CrawlState.COMPLETED

    @pytest.mark.parametrize(
        "cursor",
        [
            "https://fc.example/v2/crawl/job-999?skip=1",  # another crawl
            "https://fc.example/latest/meta-data/",
            "https://fc.example/v2/crawl/job-999/%2e%2e/job-123/x?skip=1",
            "https://fc.example/v2/crawl/job-123%2F..%2Fjob-999?skip=1",
            "https://fc.example/v2/crawl/job-123/extra?skip=1",
            "https://fc.example//v2/crawl/job-123?skip=1",
            "not a url",
            {"url": "https://fc.example/v2/crawl/job-123?skip=1"},
        ],
    )
    async def test_an_unusable_cursor_ends_paging_and_keeps_the_pages(
        self, monkeypatch, caplog, cursor
    ):
        """A `next` that is not this crawl's status path is never requested;
        paging stops with what was collected, and a finished job reads as
        running so the next poll fetches the rest by `skip`."""
        firecrawl, adapter = self._adapter(monkeypatch)
        monkeypatch.setenv("FIRECRAWL_BASE_URL", "https://fc.example")
        monkeypatch.setattr("src.utils.refusals._seen", {})
        asked: list[str] = []

        async def fake_request_json(method, url, **kwargs):
            asked.append(url)
            return {"status": "completed", "data": [self._item(PAGE_A)], "next": cursor}

        monkeypatch.setattr(firecrawl, "request_json", fake_request_json)
        with caplog.at_level("WARNING", logger=firecrawl.__name__):
            status = await adapter.crawl_status("job-123")
        assert asked == ["https://fc.example/v2/crawl/job-123"]
        assert [p.url for p in status.pages] == [PAGE_A]
        assert status.state is CrawlState.RUNNING and status.error is None
        assert "pagination stopped" in caplog.text and "test-key" not in caplog.text
        assert any(r.getMessage().startswith("[guard:firecrawl.cursor]") for r in caplog.records)
        assert "skip=1" not in caplog.text

    async def test_an_unusable_cursor_with_nothing_collected_keeps_the_state(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)

        async def fake_request_json(method, url, **kwargs):
            return {"status": "completed", "data": [], "next": "https://fc.example/elsewhere"}

        monkeypatch.setattr(firecrawl, "request_json", fake_request_json)
        status = await adapter.crawl_status("job-123")
        assert status.state is CrawlState.COMPLETED and status.pages == []

    async def test_the_logged_cursor_is_capped(self, monkeypatch, caplog):
        firecrawl, adapter = self._adapter(monkeypatch)
        monkeypatch.setattr("src.utils.refusals._seen", {})
        cursor = "https://fc.example/" + "x" * 5000

        async def fake_request_json(method, url, **kwargs):
            return {"status": "scraping", "data": [], "next": cursor}

        monkeypatch.setattr(firecrawl, "request_json", fake_request_json)
        with caplog.at_level("WARNING", logger=firecrawl.__name__):
            await adapter.crawl_status("job-123")
        (record,) = caplog.records
        assert len(record.getMessage()) < 400

    async def test_page_status_code_mapping(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)

        async def fake_status(self, crawl_id, skip=0, page_url=None):
            return {
                "status": "scraping",
                "data": [
                    {"markdown": "x" * 50, "metadata": {"url": PAGE_A, "statusCode": 404}},
                    {"markdown": "", "metadata": {"url": PAGE_B, "statusCode": 200}},
                ],
                "next": None,
            }

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "crawl_status", fake_status)
        status = await adapter.crawl_status("job-123")

        assert status.state is CrawlState.RUNNING
        not_found, empty = status.pages
        assert not_found.error.type == WebErrorType.NOT_FOUND
        assert empty.error.type == WebErrorType.EMPTY

    async def test_failed_job_carries_error(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)

        async def fake_status(self, crawl_id, skip=0, page_url=None):
            return {"status": "failed", "error": "crawl exploded", "data": [], "next": None}

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "crawl_status", fake_status)
        status = await adapter.crawl_status("job-123")
        assert status.state is CrawlState.FAILED
        assert "crawl exploded" in status.error.message

    async def test_map_site_maps_links_and_tolerates_strings(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)
        captured = {}

        async def fake_map(self, payload):
            captured.update(payload)
            return {
                "success": True,
                "links": [
                    {"url": PAGE_A, "title": "Intro", "description": "The intro"},
                    PAGE_B,
                ],
            }

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "map_site", fake_map)
        links = await adapter.map_site(MapRequest(url=SITE, query="setup", limit=50), {})

        assert captured == {"url": SITE, "limit": 50, "search": "setup"}
        assert links[0] == UrlInfo(url=PAGE_A, title="Intro", description="The intro")
        assert links[1] == UrlInfo(url=PAGE_B)

    async def test_cancel_never_raises(self, monkeypatch):
        firecrawl, adapter = self._adapter(monkeypatch)

        async def fake_cancel(self, crawl_id):
            raise firecrawl.httpx.HTTPError("boom")

        monkeypatch.setattr(firecrawl.FirecrawlAPI, "cancel_crawl", fake_cancel)
        await adapter.cancel_crawl("job-123")  # must not raise


# ---------------------------------------------------------------------------
# Tool factory + WebCrawl / WebMap behavior (fake adapter + fake backend)
# ---------------------------------------------------------------------------


class FakeBackend:
    def __init__(self):
        self.files: dict = {}
        self.filesystem_config = SimpleNamespace(enable_path_validation=False)

    def normalize_path(self, p):
        return p

    def validate_path(self, p):
        return True

    async def awrite_text(self, p, content):
        self.files[p] = content
        return True


class _RecordingClient:
    def create_run(self, **kwargs):
        return None

    def update_run(self, **kwargs):
        return None


class FakeAdapter:
    name = "fake"

    def __init__(self, statuses=None, links=None):
        self.statuses = list(statuses or [])
        self.links = links or []
        self.started: CrawlRequest | None = None
        self.cancelled = False
        self.status_skips: list = []

    async def start_crawl(self, req, native_params):
        self.started = req
        return CrawlJob(id="job-1", provider=self.name)

    async def crawl_status(self, job_id, skip=0):
        self.status_skips.append(skip)
        return self.statuses.pop(0)

    async def cancel_crawl(self, job_id):
        self.cancelled = True

    async def map_site(self, req, native_params):
        return self.links


def _make_tools(monkeypatch, adapter):
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-key")
    monkeypatch.setattr(crawl_mod, "_ADAPTER_BUILDERS", {"firecrawl": lambda: adapter})
    monkeypatch.setattr(crawl_mod, "_POLL_INTERVAL", 0.0)
    backend = FakeBackend()
    tools = crawl_mod.create_crawl_tools(backend)
    return tools, backend


class TestCreateCrawlTools:
    def test_builds_both_tools(self, monkeypatch):
        tools, _ = _make_tools(monkeypatch, FakeAdapter())
        assert [t.name for t in tools] == ["WebCrawl", "WebMap"]

    def test_missing_key_returns_no_tools(self, monkeypatch):
        monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
        assert crawl_mod.create_crawl_tools(FakeBackend()) == []

    def test_unknown_provider_returns_no_tools(self, monkeypatch):
        monkeypatch.setattr(crawl_mod, "get_crawl_provider", lambda: "nope")
        assert crawl_mod.create_crawl_tools(FakeBackend()) == []


@pytest.mark.asyncio
class TestWebCrawlTool:
    def _statuses(self):
        return [
            CrawlStatus(
                state=CrawlState.RUNNING,
                total=3,
                completed=1,
                pages=[CrawlPage(url=PAGE_A, title="Intro", markdown="intro body")],
            ),
            CrawlStatus(
                state=CrawlState.COMPLETED,
                total=3,
                completed=2,
                pages=[
                    CrawlPage(url=PAGE_B, title="Setup", markdown="setup body"),
                    CrawlPage(
                        url=f"{SITE}/broken",
                        error=WebError(type=WebErrorType.NOT_FOUND, message="gone"),
                    ),
                ],
            ),
        ]

    async def test_dumps_pages_and_meters_per_page(self, monkeypatch):
        adapter = FakeAdapter(statuses=self._statuses())
        tools, backend = _make_tools(monkeypatch, adapter)
        web_crawl = tools[0]
        tracker = start_tool_tracking()
        try:
            content, artifact = await web_crawl.coroutine(url=SITE, limit=10)
        finally:
            set_tool_tracker(None)

        # Two ok pages written under work/crawl/<host>/ plus the index.
        assert backend.files["work/crawl/docs.site.example/guide-intro.md"].endswith("intro body")
        assert "Source: " + PAGE_A in backend.files["work/crawl/docs.site.example/guide-intro.md"]
        assert "work/crawl/docs.site.example/guide-setup.md" in backend.files
        index_lines = [
            json.loads(line)
            for line in backend.files["work/crawl/docs.site.example/index.jsonl"].strip().splitlines()
        ]
        assert len(index_lines) == 3
        assert index_lines[0] == {"url": PAGE_A, "title": "Intro", "file": "guide-intro.md"}
        assert "error" in index_lines[2]

        # Metered per delivered page, batch by batch.
        assert tracker.get_summary() == {"FirecrawlCrawlTool": 2}
        # Incremental skip offsets passed to the adapter.
        assert adapter.status_skips == [0, 1]

        assert "Crawled 2 page(s)" in content
        assert artifact["pages"] == 2 and artifact["failures"] == 1
        assert artifact["state"] == "completed"

    @pytest.mark.parametrize("limit", [0, 101])
    async def test_a_limit_out_of_range_is_refused(self, monkeypatch, limit):
        """Refused rather than clamped, so a smaller crawl never reads as the site."""
        adapter = FakeAdapter()
        tools, backend = _make_tools(monkeypatch, adapter)
        content, artifact = await tools[0].coroutine(url=SITE, limit=limit)
        assert content == (
            f"limit must be 1 to 100 pages; {limit} given. Call again with a limit in that range."
        )
        assert adapter.started is None and not backend.files

    async def test_a_crawl_that_reaches_its_limit_says_the_site_may_have_more(
        self, monkeypatch
    ):
        adapter = FakeAdapter(
            statuses=[
                CrawlStatus(
                    state=CrawlState.COMPLETED,
                    total=1,
                    completed=1,
                    pages=[CrawlPage(url=PAGE_A, title="Intro", markdown="body")],
                )
            ]
        )
        tools, _ = _make_tools(monkeypatch, adapter)
        content, _ = await tools[0].coroutine(url=SITE, limit=1)
        assert "stopped at your limit of 1 pages, so the site may have more" in content

    async def test_a_crawl_that_finds_nothing_says_so(self, monkeypatch):
        adapter = FakeAdapter(
            statuses=[CrawlStatus(state=CrawlState.COMPLETED, total=0, completed=0)]
        )
        tools, _ = _make_tools(monkeypatch, adapter)
        content, _ = await tools[0].coroutine(url=SITE)
        assert content.startswith(f"The crawl finished and found no pages at {SITE}.")

    async def test_an_output_dir_outside_the_workspace_is_refused_before_the_crawl(
        self, monkeypatch
    ):
        """Every delivered page is billed, so a folder no page could be written
        to is refused before the provider is asked for anything."""
        adapter = FakeAdapter()
        tools, backend = _make_tools(monkeypatch, adapter)
        backend.filesystem_config.enable_path_validation = True
        backend.validate_path = lambda p: not p.startswith("/etc")
        content, artifact = await tools[0].coroutine(url=SITE, output_dir="/etc/crawl")
        assert content.startswith("output_dir /etc/crawl is not a folder you can write to.")
        assert adapter.started is None and artifact["error"] == "output_dir"

    @pytest.mark.parametrize(
        "route",
        [
            pytest.param(SimpleNamespace(refuses_writes=True), id="refuses-writes"),
            pytest.param(SimpleNamespace(is_writable=lambda p: False), id="read-only-store"),
        ],
    )
    async def test_an_output_dir_on_a_read_only_route_is_refused_before_the_crawl(
        self, monkeypatch, route
    ):
        """Inside the workspace is not enough: a mounted route such as the
        transcripts refuses every write the sandbox check would allow."""
        adapter = FakeAdapter()
        tools, backend = _make_tools(monkeypatch, adapter)
        backend.route_for = lambda p: route if p.startswith(".agents/") else None
        content, _ = await tools[0].coroutine(url=SITE, output_dir=".agents/threads")
        assert content.startswith("output_dir .agents/threads is not a folder you can write to.")
        assert adapter.started is None

    async def test_an_output_dir_the_turn_may_not_save_to_is_refused_before_the_crawl(
        self, monkeypatch
    ):
        """Another workspace's memory, on a teammate's call: no route of the
        turn's covers it, so only the backend's own rule can say."""
        adapter = FakeAdapter()
        tools, backend = _make_tools(monkeypatch, adapter)
        backend.write_refusal = lambda p: "Not saved." if "/.agents/memory/" in p else None
        content, _ = await tools[0].coroutine(url=SITE, output_dir="../Macro/.agents/memory")
        assert content.startswith("output_dir ../Macro/.agents/memory is not a folder you can write to.")
        assert adapter.started is None

    async def test_a_job_the_provider_failed_keeps_its_reason(self, monkeypatch):
        adapter = FakeAdapter(
            statuses=[
                CrawlStatus(
                    state=CrawlState.FAILED,
                    total=0,
                    completed=0,
                    error=WebError(
                        type=WebErrorType.PROVIDER_ERROR, message="URL is blocked by robots.txt"
                    ),
                )
            ]
        )
        tools, _ = _make_tools(monkeypatch, adapter)
        content, _ = await tools[0].coroutine(url=SITE)
        assert content.startswith(
            "The crawl stopped early: the crawl service reports the crawl failed "
            "(URL is blocked by robots.txt). Call again only if that reason can change"
        )

    async def test_a_failed_write_keeps_the_exception_out_of_the_index(self, monkeypatch):
        adapter = FakeAdapter(
            statuses=[
                CrawlStatus(
                    state=CrawlState.COMPLETED,
                    total=1,
                    completed=1,
                    pages=[CrawlPage(url=PAGE_A, title="Intro", markdown="body")],
                )
            ]
        )
        tools, backend = _make_tools(monkeypatch, adapter)
        written = backend.awrite_text

        async def flaky_write(p, content):
            if p.endswith(".md"):
                raise OSError("/internal/path: disk quota exceeded")
            return await written(p, content)

        backend.awrite_text = flaky_write
        await tools[0].coroutine(url=SITE)
        index = backend.files["work/crawl/docs.site.example/index.jsonl"]
        assert "Could not write the page's file" in index and "/internal/path" not in index

    async def test_output_dir_override(self, monkeypatch):
        adapter = FakeAdapter(
            statuses=[
                CrawlStatus(
                    state=CrawlState.COMPLETED,
                    total=1,
                    completed=1,
                    pages=[CrawlPage(url=PAGE_A, title="Intro", markdown="body")],
                )
            ]
        )
        tools, backend = _make_tools(monkeypatch, adapter)
        await tools[0].coroutine(url=SITE, output_dir="work/mytask/crawl")
        assert "work/mytask/crawl/docs.site.example/guide-intro.md" in backend.files

    @pytest.mark.parametrize(
        ("error", "says"),
        [
            pytest.param(
                WebError(
                    type=WebErrorType.PROVIDER_ERROR,
                    message="include_paths: unclosed group",
                    http_status=400,
                    native_kind=BAD_ARGUMENTS,
                ),
                "the arguments were rejected (include_paths: unclosed group). "
                "Correct them and call again.",
                id="bad-arguments",
            ),
            pytest.param(
                WebError(type=WebErrorType.FORBIDDEN, message='{"raw": 1}', http_status=401),
                "rejected this deployment's API key. Retrying will not help",
                id="key-rejected",
            ),
            pytest.param(
                WebError(type=WebErrorType.FORBIDDEN, message='{"raw": 1}', http_status=403),
                "does not crawl this site. Retrying will not help; WebFetch",
                id="site-refused",
            ),
            pytest.param(
                WebError(type=WebErrorType.RATE_LIMITED, message='{"raw": 1}', http_status=429),
                "Wait a minute, then call again.",
                id="rate-limited",
            ),
            pytest.param(
                WebError(type=WebErrorType.PROVIDER_ERROR, message='{"raw": 1}', http_status=400),
                "refused the request as invalid. Check url and any path patterns",
                id="invalid-unattributed",
            ),
            pytest.param(
                WebError(type=WebErrorType.PROVIDER_ERROR, message='{"raw": 1}', http_status=502),
                "failed on its side. Call again in a minute",
                id="provider-error",
            ),
        ],
    )
    async def test_start_failure_says_what_to_do_next(self, monkeypatch, error, says):
        """The provider's own body never reaches the model; the next step does."""
        adapter = FakeAdapter()

        async def failing_start(req, native_params):
            raise WebToolError(error)

        adapter.start_crawl = failing_start
        tools, backend = _make_tools(monkeypatch, adapter)
        content, artifact = await tools[0].coroutine(url=SITE)
        assert content.startswith("Crawl not started: ") and says in content
        assert '{"raw"' not in content
        assert artifact["error"] == error.type.value and not backend.files

    async def test_cancellation_cancels_provider_job(self, monkeypatch):
        adapter = FakeAdapter()

        async def hanging_status(job_id, skip=0):
            raise asyncio.CancelledError()

        adapter.crawl_status = hanging_status
        tools, _ = _make_tools(monkeypatch, adapter)
        with pytest.raises(asyncio.CancelledError):
            await tools[0].coroutine(url=SITE)
        assert adapter.cancelled

    async def test_a_stop_while_a_batch_is_written_still_counts_it(self, monkeypatch):
        tools, backend = _make_tools(monkeypatch, FakeAdapter(statuses=self._statuses()))

        async def stopped_write(p, content):
            raise asyncio.CancelledError()

        backend.awrite_text = stopped_write
        tracker = start_tool_tracking()
        try:
            with pytest.raises(asyncio.CancelledError):
                await tools[0].coroutine(url=SITE)
        finally:
            set_tool_tracker(None)
        assert tracker.get_summary() == {"FirecrawlCrawlTool": 1}

    async def test_repeated_poll_failures_abort_and_cancel(self, monkeypatch):
        adapter = FakeAdapter()

        async def broken_status(job_id, skip=0):
            raise WebToolError(WebError(type=WebErrorType.PROVIDER_ERROR, message="poll down"))

        adapter.crawl_status = broken_status
        tools, _ = _make_tools(monkeypatch, adapter)
        content, artifact = await tools[0].coroutine(url=SITE)
        assert adapter.cancelled
        assert content.startswith(
            "The crawl stopped early: the crawl service stopped answering, so the crawl "
            "was cancelled."
        )
        assert "poll down" not in content
        assert artifact["pages"] == 0
        # The artifact must not claim the crawl is still running.
        assert artifact["state"] == "cancelled"

    @pytest.mark.parametrize(
        ("final", "cap", "outcome", "error_class"),
        [
            pytest.param(CrawlState.COMPLETED, False, None, None, id="completed"),
            pytest.param(CrawlState.CANCELLED, False, "error", "provider_error", id="cancelled-by-provider"),
            pytest.param(CrawlState.RUNNING, True, "unavailable", "timeout", id="time-cap"),
        ],
    )
    async def test_a_crawl_that_did_not_finish_marks_why(
        self, monkeypatch, final, cap, outcome, error_class
    ):
        """A crawl the provider stopped is its failure; one still running at
        our cap is a site too big or slow, as a slow page is for WebFetch."""
        adapter = FakeAdapter(
            statuses=[CrawlStatus(state=final, total=1, completed=0)]
        )
        tools, _ = _make_tools(monkeypatch, adapter)
        if cap:
            monkeypatch.setattr(crawl_mod, "_CRAWL_TIMEOUT", 0.0)
        tool_run = RunTree(name="WebCrawl", run_type="tool", client=_RecordingClient())

        with tracing_context(parent=tool_run):
            _, artifact = await tools[0].coroutine(url=SITE)

        assert tool_run.metadata.get("tool_outcome") == outcome
        assert tool_run.metadata.get("error_class") == error_class
        assert artifact["state"] == ("completed" if final is CrawlState.COMPLETED else "cancelled")
        # Only the cap cancels the job itself.
        assert adapter.cancelled is cap


@pytest.mark.asyncio
class TestWebMapTool:
    async def test_lists_links_and_bills_flat(self, monkeypatch):
        adapter = FakeAdapter(
            links=[UrlInfo(url=PAGE_A, title="Intro"), UrlInfo(url=PAGE_B)]
        )
        tools, _ = _make_tools(monkeypatch, adapter)
        web_map = tools[1]
        tracker = start_tool_tracking()
        try:
            content, artifact = await web_map.coroutine(url=SITE, query="guide")
        finally:
            set_tool_tracker(None)

        assert tracker.get_summary() == {"FirecrawlMapTool": 1}
        assert "Discovered 2 URL(s)" in content and PAGE_A in content
        assert artifact["links"][0]["title"] == "Intro"

    async def test_empty_map(self, monkeypatch):
        tools, _ = _make_tools(monkeypatch, FakeAdapter(links=[]))
        content, artifact = await tools[1].coroutine(url=SITE)
        assert "No URLs discovered" in content and artifact["links"] == []

    async def test_map_error_says_what_to_do_next(self, monkeypatch):
        adapter = FakeAdapter()

        async def failing_map(req, native_params):
            raise WebToolError(WebError(type=WebErrorType.RATE_LIMITED, message="slow down"))

        adapter.map_site = failing_map
        tools, _ = _make_tools(monkeypatch, adapter)
        content, artifact = await tools[1].coroutine(url=SITE)
        assert content == (
            "Site map failed: the crawl service is rate-limiting requests. "
            "Wait a minute, then call again."
        )
        assert artifact["error"] == "rate_limited"

    @pytest.mark.parametrize("limit", [0, 301])
    async def test_a_map_limit_out_of_range_is_refused_unbilled(self, monkeypatch, limit):
        adapter = FakeAdapter(links=[UrlInfo(url=PAGE_A)])
        tools, _ = _make_tools(monkeypatch, adapter)
        tracker = start_tool_tracking()
        try:
            content, _ = await tools[1].coroutine(url=SITE, limit=limit)
        finally:
            set_tool_tracker(None)
        assert content.startswith(f"limit must be 1 to 300 links; {limit} given.")
        assert tracker.get_summary() == {}

    async def test_a_failed_map_bills_nothing(self, monkeypatch):
        adapter = FakeAdapter()

        async def failing_map(req, native_params):
            raise WebToolError(WebError(type=WebErrorType.TIMEOUT, message="slow"))

        adapter.map_site = failing_map
        tools, _ = _make_tools(monkeypatch, adapter)
        tracker = start_tool_tracking()
        try:
            await tools[1].coroutine(url=SITE)
        finally:
            set_tool_tracker(None)
        assert tracker.get_summary() == {}

    async def test_a_map_that_reaches_its_limit_says_the_site_may_have_more(
        self, monkeypatch
    ):
        adapter = FakeAdapter(links=[UrlInfo(url=PAGE_A), UrlInfo(url=PAGE_B)])
        tools, _ = _make_tools(monkeypatch, adapter)
        content, _ = await tools[1].coroutine(url=SITE, limit=2)
        assert "stopping at your limit of 2; the site may have more" in content
