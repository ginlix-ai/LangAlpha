"""fetch_sitemap_urls bounds the whole walk, each read, and what a read may hold."""

import asyncio
import gzip

import pytest

from src.tools.web.inhouse import sitemap


@pytest.mark.asyncio
async def test_walk_that_never_ends_returns_empty_within_timeout(monkeypatch):
    """httpx's timeout restarts on every byte and every sub-sitemap, so a
    site with thousands of sub-sitemaps (or one dripping bytes) must still
    give up once the overall timeout passes."""

    async def endless_walk(domain, walk):
        await asyncio.Event().wait()

    monkeypatch.setattr(sitemap, "_find_sitemap_url", endless_walk)

    urls = await asyncio.wait_for(
        sitemap.fetch_sitemap_urls("site.example", timeout=0.2), timeout=5
    )

    assert urls == []

@pytest.mark.asyncio
async def test_walk_cut_short_keeps_the_urls_it_collected(monkeypatch):
    async def two_sitemaps(domain, walk):
        return ["https://site.example/a.xml", "https://site.example/b.xml"]

    async def parse(sitemap_url, walk):
        if sitemap_url.endswith("a.xml"):
            walk.urls.extend(["https://site.example/one", "https://site.example/two"])
            return
        await asyncio.Event().wait()

    monkeypatch.setattr(sitemap, "_find_sitemap_url", two_sitemaps)
    monkeypatch.setattr(sitemap, "_parse_sitemap", parse)

    urls = await asyncio.wait_for(
        sitemap.fetch_sitemap_urls("site.example", timeout=0.2), timeout=5
    )

    assert urls == [
        {"url": "https://site.example/one"},
        {"url": "https://site.example/two"},
    ]


_NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'


def _urlset(*locs: str) -> bytes:
    entries = "".join(f"<url><loc>{loc}</loc></url>" for loc in locs)
    return f'<?xml version="1.0"?><urlset {_NS}>{entries}</urlset>'.encode()


def _index(*locs: str) -> bytes:
    entries = "".join(f"<sitemap><loc>{loc}</loc></sitemap>" for loc in locs)
    return f'<?xml version="1.0"?><sitemapindex {_NS}>{entries}</sitemapindex>'.encode()


#: The User-Agent each read of the ``site`` fixture was sent with.
agents: list[str | None] = []


@pytest.fixture
def site(monkeypatch):
    """Serves ``pages`` by URL through a stand-in for ``fetch_capped``; every
    read is recorded with the cap it was asked under."""
    pages: dict[str, bytes] = {}
    reads: list[tuple[str, int]] = []
    agents.clear()

    async def fetch_capped(url, cap, *, user_agent=None, connect_timeout=None):
        agents.append(user_agent)
        reads.append((url, cap(b"")))
        if url not in pages:
            raise sitemap.UnexpectedStatus(404)
        return pages[url]

    monkeypatch.setattr(sitemap, "fetch_capped", fetch_capped)
    return pages, reads


@pytest.mark.asyncio
async def test_every_read_is_capped(site):
    pages, reads = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml\n"
    pages["https://site.example/s.xml"] = _urlset("https://site.example/a")

    urls = await sitemap.fetch_sitemap_urls("site.example")

    assert urls == [{"url": "https://site.example/a"}]
    assert reads == [
        ("https://site.example/robots.txt", sitemap._ROBOTS_CAP),
        ("https://site.example/s.xml", sitemap._SITEMAP_CAP),
    ]


@pytest.mark.asyncio
async def test_every_read_names_the_fetcher(site):
    """Some sites refuse a library's default User-Agent: CNBC answers 403
    and Yahoo Finance 429 to httpx's."""
    pages, reads = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml\n"
    pages["https://site.example/s.xml"] = _urlset("https://site.example/a")

    await sitemap.fetch_sitemap_urls("site.example")

    assert len(agents) == len(reads) == 2
    assert agents == [sitemap._USER_AGENT] * 2


@pytest.mark.asyncio
async def test_a_sitemap_with_a_dtd_is_refused(site, monkeypatch, caplog):
    """A DTD is where entities are declared; with none allowed, none expands."""
    monkeypatch.setattr("src.utils.refusals._seen", {})
    pages, _ = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml\n"
    pages["https://site.example/s.xml"] = (
        b'<?xml version="1.0"?><!DOCTYPE urlset [<!ENTITY a "https://site.example/entity">]>'
        b"<urlset " + _NS.encode() + b"><url><loc>&a;</loc></url></urlset>"
    )

    assert await sitemap.fetch_sitemap_urls("site.example") == []
    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:sitemap.refused]")]
    assert "site.example" in line and "DTD" in line


def test_billion_laughs_is_refused_before_any_expansion():
    laughs = (
        b'<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol">'
        + b"".join(
            f'<!ENTITY lol{i} "{("&lol%s;" % (i - 1 if i > 1 else "")) * 10}">'.encode()
            for i in range(1, 10)
        )
        + b"]><urlset><url><loc>&lol9;</loc></url></urlset>"
    )
    with pytest.raises(ValueError, match="DTD"):
        sitemap._sitemap_locs(laughs)


@pytest.mark.asyncio
async def test_a_gzipped_sitemap_is_read(site):
    pages, _ = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml.gz\n"
    pages["https://site.example/s.xml.gz"] = gzip.compress(_urlset("https://site.example/a"))

    assert await sitemap.fetch_sitemap_urls("site.example") == [{"url": "https://site.example/a"}]


def test_a_gzip_bomb_is_inflated_no_further_than_the_cap(monkeypatch):
    monkeypatch.setattr(sitemap, "_SITEMAP_CAP", 64 * 1024)
    bomb = gzip.compress(b"\0" * (64 * 1024 * 1024))
    assert len(bomb) < 128 * 1024
    with pytest.raises(ValueError, match="cap"):
        sitemap._inflated(bomb)


@pytest.mark.asyncio
async def test_a_sitemap_gzipped_in_several_members_is_read_whole(site):
    pages, _ = site
    xml = _urlset("https://site.example/a", "https://site.example/b")
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml.gz\n"
    pages["https://site.example/s.xml.gz"] = gzip.compress(xml[:40]) + gzip.compress(xml[40:])

    assert await sitemap.fetch_sitemap_urls("site.example") == [
        {"url": "https://site.example/a"},
        {"url": "https://site.example/b"},
    ]


def test_gzip_members_share_one_cap(monkeypatch):
    monkeypatch.setattr(sitemap, "_SITEMAP_CAP", 64 * 1024)
    member = gzip.compress(b"\0" * (48 * 1024))
    assert len(sitemap._inflated(member)) == 48 * 1024
    with pytest.raises(ValueError, match="cap"):
        sitemap._inflated(member + member)


@pytest.mark.asyncio
async def test_a_sitemap_of_many_empty_gzip_members_is_refused_after_a_few(
    site, monkeypatch, caplog
):
    """Each member's remainder is a copy of the rest of the body, so the
    members read are counted, not the body's length."""
    import zlib

    monkeypatch.setattr("src.utils.refusals._seen", {})
    made: list[int] = []
    real = zlib.decompressobj
    monkeypatch.setattr(
        sitemap.zlib, "decompressobj", lambda *a: made.append(1) or real(*a)
    )
    pages, _ = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/s.xml.gz\n"
    pages["https://site.example/s.xml.gz"] = gzip.compress(b"") * 100_000 + gzip.compress(
        _urlset("https://site.example/a")
    )

    assert await sitemap.fetch_sitemap_urls("site.example") == []
    assert len(made) == sitemap._MAX_GZIP_MEMBERS
    assert any(
        r.getMessage().startswith("[guard:sitemap.refused]") and "members" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_an_index_is_followed_for_its_first_children_only(site):
    pages, reads = site
    children = [f"https://site.example/s{i}.xml" for i in range(50)]
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/index.xml\n"
    pages["https://site.example/index.xml"] = _index(*children)

    await sitemap.fetch_sitemap_urls("site.example")

    followed = [url for url, _ in reads if url in children]
    assert followed == children[: sitemap._MAX_INDEX_CHILDREN]


@pytest.mark.asyncio
async def test_nested_indexes_stop_at_the_depth_cap(site):
    pages, reads = site
    pages["https://site.example/robots.txt"] = b"Sitemap: https://site.example/i0.xml\n"
    for depth in range(10):
        pages[f"https://site.example/i{depth}.xml"] = _index(f"https://site.example/i{depth + 1}.xml")

    await sitemap.fetch_sitemap_urls("site.example")

    assert [url for url, _ in reads if "/i" in url] == [
        f"https://site.example/i{depth}.xml" for depth in range(sitemap._MAX_DEPTH)
    ]


@pytest.mark.asyncio
async def test_a_walk_makes_a_bounded_number_of_reads(site):
    pages, reads = site
    listed = "".join(f"Sitemap: https://site.example/i{i}.xml\n" for i in range(5))
    pages["https://site.example/robots.txt"] = listed.encode()
    for i in range(5):
        pages[f"https://site.example/i{i}.xml"] = _index(
            *(f"https://site.example/i{i}-{j}.xml" for j in range(10))
        )

    await sitemap.fetch_sitemap_urls("site.example")

    assert len(reads) == sitemap._MAX_READS



class _Unscanned(list):
    """A walk's collected URLs, which no membership test may scan."""

    def __contains__(self, item):
        raise AssertionError("scanned the collected URLs for one membership test")


@pytest.mark.asyncio
async def test_a_sitemap_of_many_urls_is_deduplicated_without_scanning_those_collected(site):
    """Each URL costs one set lookup, so a walk allowed tens of thousands of
    URLs stays linear in them."""
    pages, _reads = site
    locs = [f"https://site.example/p/{i}" for i in range(40_000)]
    pages["https://site.example/s.xml"] = _urlset(*locs[:10], *locs)
    walk = sitemap._Walk(40_000, urls=_Unscanned())

    await sitemap._parse_sitemap("https://site.example/s.xml", walk)

    assert list(walk.urls) == locs


@pytest.mark.asyncio
async def test_a_host_silent_on_https_still_gets_its_http_sitemap(monkeypatch):
    """A port that never answers costs one connect timeout, not the walk."""
    import httpx

    from src.utils import guarded_fetch

    monkeypatch.setattr(sitemap, "_CONNECT_TIMEOUT", 0.05)

    class Silent(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            if request.url.scheme == "https":
                await asyncio.sleep(request.extensions["timeout"]["connect"])
                raise httpx.ConnectTimeout("no answer", request=request)
            if request.url.path == "/robots.txt":
                return httpx.Response(200, content=b"Sitemap: http://site.example/s.xml\n")
            return httpx.Response(200, content=_urlset("http://site.example/a"))

    monkeypatch.setattr(guarded_fetch, "GuardedAsyncTransport", Silent)

    urls = await sitemap.fetch_sitemap_urls("site.example", timeout=1.0)

    assert urls == [{"url": "http://site.example/a"}]
