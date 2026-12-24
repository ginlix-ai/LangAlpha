"""The SEC proxy: the User-Agent it names, and the scrollbar it splices into a filing."""

import asyncio
import gzip
import tracemalloc
import zlib

import httpx
import pytest
from fastapi import HTTPException

from src.server.app import sec_proxy
from src.server.app.sec_proxy import _with_filing_scrollbars

_FILING = "https://www.sec.gov/Archives/edgar/data/320193/000032019326000010/a.htm"


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]


class _Unread(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self):
        yield self._body


def _serve(monkeypatch, answer) -> None:
    """Every client the proxy opens is answered by ``answer``, its body unread
    as a network transport leaves it (``content=`` bytes are read, and decoded,
    when the response is built)."""

    def unread(request: httpx.Request) -> httpx.Response:
        response = answer(request)
        if not isinstance(response.stream, httpx.ByteStream):
            return response
        return httpx.Response(
            response.status_code, headers=response.headers, stream=_Unread(b"".join(response.stream))
        )

    real = httpx.AsyncClient
    monkeypatch.setattr(sec_proxy.httpx, "AsyncClient",
                        lambda **kwargs: real(transport=httpx.MockTransport(unread), **kwargs))


@pytest.fixture
def requests(monkeypatch):
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, content=b"<html></html>", headers={"content-type": "text/html"})

    _serve(monkeypatch, answer)
    return sent


def test_the_proxy_sends_the_declared_identity(monkeypatch, requests):
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    (request,) = requests
    assert request.headers["User-Agent"] == "Jane Doe jane@doe-research.dev"
    # Compressed: EDGAR sends a filing at a tenth of its size or less.
    assert request.headers["Accept-Encoding"] == "gzip"


def test_a_url_off_the_sec_hosts_is_refused_and_logged_by_host(monkeypatch, requests, caplog):
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url="https://internal.example/a?key=secret"))
    assert refused.value.status_code == 400
    assert requests == []
    (line,) = _guard_lines(caplog, "sec_proxy.destination")
    assert "internal.example" in line and "secret" not in line


def test_without_an_identity_the_proxy_answers_503_and_sends_nothing(monkeypatch, requests):
    monkeypatch.delenv("EDGAR_IDENTITY", raising=False)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 503
    assert requests == []

_INSET_TRACK = b"::-webkit-scrollbar-track{background:transparent;margin:4px}"


def test_splices_after_head_and_never_before_the_doctype():
    body = (
        b'<?xml version="1.0"?><!DOCTYPE html><html>'
        b'<head lang="en"><title>10-K</title></head><body></body></html>'
    )
    out = _with_filing_scrollbars(body)
    assert out.startswith(
        b'<?xml version="1.0"?><!DOCTYPE html><html><head lang="en"><style>'
    )
    assert _INSET_TRACK in out


def test_leaves_a_filing_without_a_head_untouched():
    body = b"<html><body>no head</body></html>"
    assert _with_filing_scrollbars(body) is body


def test_leaves_a_filing_with_its_own_webkit_scrollbar_untouched():
    body = b"<html><head><style>::-webkit-scrollbar{width:6px}</style></head><body></body></html>"
    assert _with_filing_scrollbars(body) is body


def _redirecting(monkeypatch, location: str) -> list[httpx.Request]:
    """The SEC host answers 302 to ``location``; every request is recorded."""
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        if request.url.host in sec_proxy.ALLOWED_HOSTS:
            return httpx.Response(302, headers={"location": location})
        return httpx.Response(200, content=b"inside", headers={"content-type": "text/plain"})

    _serve(monkeypatch, answer)
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    return sent


@pytest.mark.parametrize(
    "location",
    [
        "http://169.254.169.254/latest/meta-data/",
        "https://internal.example/",
        "https://www.sec.gov@internal.example/",
        "http://www.sec.gov/Archives/a.htm",  # off https
    ],
)
def test_a_redirect_off_the_sec_hosts_is_refused_and_never_fetched(monkeypatch, location, caplog):
    sent = _redirecting(monkeypatch, location)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502
    assert [request.url.host for request in sent] == ["www.sec.gov"]
    (line,) = _guard_lines(caplog, "sec_proxy.redirect")
    assert "meta-data" not in line and "/Archives" not in line


def test_a_redirect_between_sec_hosts_is_followed(monkeypatch):
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        if request.url.host == "sec.gov":
            return httpx.Response(301, headers={"location": "https://www.sec.gov/Archives/a.htm"})
        return httpx.Response(200, content=b"<html></html>", headers={"content-type": "text/html"})

    _serve(monkeypatch, answer)
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    response = asyncio.run(sec_proxy.proxy_sec_document(url="https://sec.gov/Archives/a.htm"))
    assert response.status_code == 200
    assert [str(request.url) for request in sent] == [
        "https://sec.gov/Archives/a.htm",
        "https://www.sec.gov/Archives/a.htm",
    ]


def test_a_redirect_loop_on_sec_hosts_gives_up(monkeypatch, caplog):
    sent = _redirecting(monkeypatch, _FILING)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502
    assert len(sent) == sec_proxy._MAX_REDIRECTS + 1
    assert _guard_lines(caplog, "sec_proxy.redirect")


def _answering(monkeypatch, response: httpx.Response) -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        return response

    _serve(monkeypatch, answer)
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")


def test_a_filing_runs_in_an_opaque_origin_with_no_script(monkeypatch):
    _answering(monkeypatch, httpx.Response(
        200, content=b"<html><head></head><script>alert(1)</script></html>",
        headers={"content-type": "text/html; charset=windows-1252"},
    ))
    response = asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    csp = response.headers["content-security-policy"]
    directives = [d.strip() for d in csp.split(";")]
    sandbox = next(d for d in directives if d.startswith("sandbox"))
    assert "allow-same-origin" not in sandbox and "allow-scripts" not in sandbox
    assert "default-src 'none'" in directives
    assert not any(d.startswith("script-src") for d in directives)
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["content-type"] == "text/html; charset=windows-1252"
    assert "content-disposition" not in response.headers


@pytest.mark.parametrize("upstream", ["image/svg+xml", "application/xhtml+xml", "application/pdf", "text/xml"])
def test_anything_but_html_or_text_is_handed_over_as_a_download(monkeypatch, upstream, caplog):
    _answering(monkeypatch, httpx.Response(200, content=b"<svg onload=alert(1)/>",
                                           headers={"content-type": upstream}))
    response = asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert response.headers["content-type"] == "application/octet-stream"
    assert response.headers["content-disposition"] == "attachment"
    assert "sandbox" in response.headers["content-security-policy"]
    (line,) = _guard_lines(caplog, "sec_proxy.download_only")
    assert upstream in line


def test_a_document_declaring_more_than_the_cap_is_refused_unread(monkeypatch, caplog):
    monkeypatch.setattr(sec_proxy, "_MAX_DOCUMENT_BYTES", 1024)
    _answering(monkeypatch, httpx.Response(
        200, content=b"x" * 2048, headers={"content-type": "text/html"},
    ))
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502
    (line,) = _guard_lines(caplog, "sec_proxy.document_size")
    assert "www.sec.gov" in line


def test_a_document_streaming_past_the_cap_is_cut_off(monkeypatch):
    monkeypatch.setattr(sec_proxy, "_MAX_DOCUMENT_BYTES", 1024)
    read: list[int] = []

    async def body():
        for _ in range(100):
            read.append(1)
            yield b"x" * 512

    _answering(monkeypatch, httpx.Response(
        200, content=body(), headers={"content-type": "text/html"},
    ))
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502
    assert len(read) < 100


def test_an_encoding_the_proxy_does_not_read_is_refused(monkeypatch, caplog):
    _answering(monkeypatch, httpx.Response(
        200, content=b"\x00\x01", headers={"content-type": "text/html", "content-encoding": "br"},
    ))
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502
    (line,) = _guard_lines(caplog, "sec_proxy.encoding")
    assert "'br'" in line


def test_a_compressed_filing_is_still_shown(monkeypatch):
    _answering(monkeypatch, httpx.Response(
        200, content=gzip.compress(b"<html><body>10-K</body></html>"),
        headers={"content-type": "text/html", "content-encoding": "gzip"},
    ))
    response = asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert response.body == b"<html><body>10-K</body></html>"


def test_a_compressed_filing_arriving_in_many_chunks_is_decoded_whole(monkeypatch):
    filing = b"<html><head></head><body>" + b"Item 7. MD&A " * 200_000 + b"</body></html>"
    packed = gzip.compress(filing)

    async def body():
        for start in range(0, len(packed), 1000):
            yield packed[start : start + 1000]

    _answering(monkeypatch, httpx.Response(
        200, content=body(), headers={"content-type": "text/html", "content-encoding": "gzip"},
    ))
    response = asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert response.body == _with_filing_scrollbars(filing)


@pytest.mark.parametrize("step", [None, 9])
def test_a_filing_compressed_in_several_members_is_decoded_whole(monkeypatch, step):
    """Members back to back, in one chunk or cut anywhere between chunks."""
    halves = (b"<html><body>Item 1. ", b"Item 1A.</body></html>")
    packed = b"".join(gzip.compress(half) for half in halves)

    async def body():
        for start in range(0, len(packed), step or len(packed)):
            yield packed[start : start + (step or len(packed))]

    _answering(monkeypatch, httpx.Response(
        200, content=body(), headers={"content-type": "text/html", "content-encoding": "gzip"},
    ))
    response = asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert response.body == b"".join(halves)


def test_members_together_past_the_cap_are_refused(monkeypatch):
    monkeypatch.setattr(sec_proxy, "_MAX_DOCUMENT_BYTES", 1000)
    packed = gzip.compress(bytes(600)) + gzip.compress(bytes(600))
    _answering(monkeypatch, httpx.Response(
        200, content=packed, headers={"content-type": "text/html", "content-encoding": "gzip"},
    ))
    with pytest.raises(HTTPException) as refused:
        asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    assert refused.value.status_code == 502


def test_a_small_compressed_chunk_is_never_inflated_past_the_cap(monkeypatch):
    """64 MB of zeros arrives as about 64 KB of gzip in one chunk; decoding it
    whole before the cap is checked would hold all 64 MB at once."""
    monkeypatch.setattr(sec_proxy, "_MAX_DOCUMENT_BYTES", 1024 * 1024)
    packer = zlib.compressobj(wbits=zlib.MAX_WBITS | 16)
    zeros = bytes(1024 * 1024)
    bomb = b"".join(packer.compress(zeros) for _ in range(64)) + packer.flush()
    assert len(bomb) < sec_proxy._MAX_DOCUMENT_BYTES
    _answering(monkeypatch, httpx.Response(
        200, content=bomb, headers={"content-type": "text/html", "content-encoding": "gzip"},
    ))
    tracemalloc.start()
    try:
        with pytest.raises(HTTPException) as refused:
            asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert refused.value.status_code == 502
    assert peak < 16 * 1024 * 1024


def test_the_fifth_concurrent_fetch_waits_for_a_slot(monkeypatch):
    release = asyncio.Event
    started = 0
    gate: asyncio.Event

    async def run():
        nonlocal started, gate
        gate = release()
        monkeypatch.setattr(sec_proxy, "_FETCH_SLOTS", asyncio.Semaphore(4))
        monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")

        async def held(url, headers):
            nonlocal started
            started += 1
            await gate.wait()
            return "done"

        monkeypatch.setattr(sec_proxy, "_fetch_document", held)
        tasks = [asyncio.create_task(sec_proxy.proxy_sec_document(url=_FILING)) for _ in range(5)]
        await asyncio.sleep(0.05)
        assert started == 4
        gate.set()
        return await asyncio.gather(*tasks)

    assert asyncio.run(run()) == ["done"] * 5
    assert started == 5


def test_a_fetch_that_cannot_get_a_slot_in_time_answers_503(monkeypatch, caplog):
    async def run():
        monkeypatch.setattr(sec_proxy, "_FETCH_SLOTS", asyncio.Semaphore(0))
        monkeypatch.setattr(sec_proxy, "_SLOT_WAIT_SECONDS", 0.01)
        monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
        await sec_proxy.proxy_sec_document(url=_FILING)

    with pytest.raises(HTTPException) as busy:
        asyncio.run(run())
    assert busy.value.status_code == 503
    assert busy.value.headers["Retry-After"] == "5"
    (line,) = _guard_lines(caplog, "sec_proxy.busy")
    assert "/api/v1/sec-proxy/document" in line


def test_the_slot_is_released_when_the_fetch_fails(monkeypatch):
    async def run():
        slots = asyncio.Semaphore(1)
        monkeypatch.setattr(sec_proxy, "_FETCH_SLOTS", slots)
        monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")

        async def boom(url, headers):
            raise HTTPException(status_code=502, detail="x")

        monkeypatch.setattr(sec_proxy, "_fetch_document", boom)
        with pytest.raises(HTTPException):
            await sec_proxy.proxy_sec_document(url=_FILING)
        return slots._value

    assert asyncio.run(run()) == 1
