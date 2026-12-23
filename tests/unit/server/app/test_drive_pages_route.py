"""A framed Drive page and its files over HTTP, through the app's middleware:
any origin may read one and none with credentials, a miss included; a range is
of the stored bytes; and an HTML one comes with the bridge asked for."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from src.server.app import drive_pages
from src.server.app.middleware import install_middleware
from src.server.preview_proxy.page_bridge import bridge_for
from src.server.services.drive import service as drive
from src.server.services.drive.service import Content, DriveError

pytestmark = pytest.mark.asyncio

URL = "/api/v1/drive-pages/grant/Q3/data.csv"
PAGE_URL = "/api/v1/drive-pages/grant/Q3/page.html"
SHA = "ab" * 32
PAGE = b"<!doctype html><html><head><title>t</title></head><body>hi</body></html>"
# Past the size the app compresses a response from.
BODY = b"a,b\n" + b"1,2\n" * 1000
FRAME = {"Origin": "null", "Accept-Encoding": "gzip", "Cookie": "session=s"}


def _opened(monkeypatch, body: bytes, content_type: str, name: str, is_text: bool = True):
    found = Content(
        space_id="s1", sha256=SHA, size=len(body), is_text=is_text, content_type=content_type,
        blob_user_id=None,
    )

    async def stream(_found, start=0, end=None):
        yield body[start:end]

    asked = AsyncMock(return_value=(SimpleNamespace(name=name), found))
    monkeypatch.setattr(drive_pages, "page_file", asked)
    monkeypatch.setattr(drive, "stream", stream)
    return asked


@pytest.fixture
def served(monkeypatch):
    return _opened(monkeypatch, BODY, "text/csv", "data.csv")


@pytest_asyncio.fixture
async def client():
    app = FastAPI()
    app.include_router(drive_pages.router)
    install_middleware(app)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as c:
        yield c


def _open_to_any_origin(resp) -> bool:
    return (
        resp.headers.get_list("access-control-allow-origin") == ["*"]
        and "access-control-allow-credentials" not in resp.headers
    )


async def test_a_frame_reads_the_file_whole(client, served):
    resp = await client.get(URL, headers=FRAME)
    assert (resp.status_code, resp.content) == (200, BODY)
    assert _open_to_any_origin(resp)
    assert resp.headers["content-type"] == "text/csv; charset=utf-8"
    assert resp.headers["content-length"] == str(len(BODY))
    # Opened by itself it has no origin of the app's.
    policy = resp.headers["content-security-policy"]
    assert "sandbox" in policy and "allow-same-origin" not in policy
    assert resp.headers["x-content-type-options"] == "nosniff"
    served.assert_awaited_once_with("grant", "Q3/data.csv", None)


async def test_a_range_is_of_the_stored_bytes(client, served):
    resp = await client.get(URL, headers={**FRAME, "Range": "bytes=4-1503"})
    assert (resp.status_code, resp.content) == (206, BODY[4:1504])
    assert resp.headers["content-range"] == f"bytes 4-1503/{len(BODY)}"
    assert "content-encoding" not in resp.headers and _open_to_any_origin(resp)
    past = await client.get(URL, headers={**FRAME, "Range": "bytes=999999-"})
    assert (past.status_code, past.headers["content-range"]) == (416, f"bytes */{len(BODY)}")


async def test_a_head_and_an_unchanged_file_send_no_body(client, served):
    head = await client.head(URL, headers=FRAME)
    assert (head.status_code, head.content) == (200, b"")
    assert head.headers["content-length"] == str(len(BODY))
    again = await client.get(URL, headers={**FRAME, "If-None-Match": head.headers["etag"]})
    assert (again.status_code, again.content) == (304, b"")


async def test_a_miss_reads_as_a_miss_and_not_as_a_refused_origin(client, served):
    served.return_value = None
    resp = await client.get(URL, headers=FRAME)
    assert resp.status_code == 404 and _open_to_any_origin(resp)
    assert resp.headers["cache-control"] == "no-store"


async def test_a_space_that_cannot_be_told_of_now_says_to_retry(client, served):
    served.side_effect = DriveError("unavailable", "try again")
    resp = await client.get(URL, headers=FRAME)
    assert resp.status_code == 503 and "retry-after" in resp.headers and _open_to_any_origin(resp)


@pytest.mark.parametrize("inject", ["comments", "view"])
async def test_a_page_comes_with_the_bridge_asked_for(client, monkeypatch, inject):
    asked = _opened(monkeypatch, PAGE, "text/html", "page.html")
    resp = await client.get(PAGE_URL, params={"inject": inject, "drive_version": 3}, headers=FRAME)
    bridge = bridge_for(inject)
    head = resp.content.index(b"<head>")
    assert head < resp.content.index(bridge.script) < resp.content.index(b"<title>")
    # The framed copy is a different document from the bytes as they are.
    assert resp.headers["etag"] == f'"{SHA}.{bridge.digest}"' and "vary" not in resp.headers
    asked.assert_awaited_once_with("grant", "Q3/page.html", 3)
    kept = {**FRAME, "If-None-Match": resp.headers["etag"]}
    again = await client.get(PAGE_URL, params={"inject": inject}, headers=kept)
    assert (again.status_code, again.content) == (304, b"")


async def test_a_page_another_frames_takes_the_nested_bridge_and_a_fetch_of_it_none(client, monkeypatch):
    _opened(monkeypatch, PAGE, "text/html", "page.html")
    framed = await client.get(PAGE_URL, headers={**FRAME, "Sec-Fetch-Dest": "iframe"})
    fetched = await client.get(PAGE_URL, headers={**FRAME, "Sec-Fetch-Dest": "empty"})
    assert bridge_for("nested").script in framed.content and fetched.content == PAGE
    # One address, two bodies: neither may stand for the other in a cache.
    assert framed.headers["vary"] == fetched.headers["vary"] == "Sec-Fetch-Dest"


@pytest.mark.parametrize("content_type", ["text/plain", "application/xhtml+xml"])
async def test_a_page_is_told_by_its_name_whatever_type_it_was_stored_under(
    client, monkeypatch, content_type
):
    _opened(monkeypatch, PAGE, content_type, "Report.HTML")
    resp = await client.get(PAGE_URL, params={"inject": "view"}, headers=FRAME)
    assert resp.headers["content-type"] == "text/html; charset=utf-8"
    assert bridge_for("view").script in resp.content


async def test_a_page_in_another_encoding_comes_as_it_is_and_names_its_own(client, monkeypatch):
    page = '<html><head><meta charset="gbk"></head><body>\u4e2d\u6587</body></html>'.encode("gbk")
    _opened(monkeypatch, page, "text/html", "page.html", is_text=False)
    resp = await client.get(PAGE_URL, params={"inject": "comments"}, headers=FRAME)
    assert resp.content == page and resp.headers["content-type"] == "text/html"


async def test_a_page_the_store_cannot_read_now_says_to_retry(client, monkeypatch):
    _opened(monkeypatch, PAGE, "text/html", "page.html")

    async def stream(_found, start=0, end=None):
        raise DriveError("unavailable", "The file's bytes cannot be read now")
        yield b""

    monkeypatch.setattr(drive, "stream", stream)
    resp = await client.get(PAGE_URL, params={"inject": "view"}, headers=FRAME)
    assert resp.status_code == 503 and "retry-after" in resp.headers
