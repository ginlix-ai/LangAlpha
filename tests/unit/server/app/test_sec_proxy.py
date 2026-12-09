"""The SEC proxy: the User-Agent it names, and the scrollbar it splices into a filing."""

import asyncio

import httpx
import pytest
from fastapi import HTTPException

from src.server.app import sec_proxy
from src.server.app.sec_proxy import _with_filing_scrollbars

_FILING = "https://www.sec.gov/Archives/edgar/data/320193/000032019326000010/a.htm"


@pytest.fixture
def requests(monkeypatch):
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, content=b"<html></html>", headers={"content-type": "text/html"})

    real = httpx.AsyncClient
    monkeypatch.setattr(sec_proxy.httpx, "AsyncClient",
                        lambda **kwargs: real(transport=httpx.MockTransport(answer), **kwargs))
    return sent


def test_the_proxy_sends_the_declared_identity(monkeypatch, requests):
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    asyncio.run(sec_proxy.proxy_sec_document(url=_FILING))
    (request,) = requests
    assert request.headers["User-Agent"] == "Jane Doe jane@doe-research.dev"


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
