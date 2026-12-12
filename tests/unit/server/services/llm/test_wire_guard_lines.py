"""A model list answered compressed is refused unread, and says so in the log."""

from __future__ import annotations

import gzip
import logging

import httpx
import pytest

from src.server.services.llm.provider_models import wire

REQ = wire.ListRequest(
    shape=wire.OPENAI, url="https://gateway.example/v1/models?key=hidden", headers={}
)


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _lines(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:llm.compressed_answer]")
    ]


@pytest.mark.asyncio
async def test_a_compressed_list_is_logged_by_host(caplog):
    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            headers={"content-encoding": "gzip"},
            stream=httpx.ByteStream(gzip.compress(b'{"data": []}')),
        )
    )

    with caplog.at_level(logging.WARNING), pytest.raises(wire.ListFetchError):
        await wire.fetch_list(REQ, transport=transport)

    [line] = _lines(caplog)
    assert "gateway.example" in line and "gzip" in line
    assert "hidden" not in line


@pytest.mark.asyncio
async def test_an_uncompressed_list_writes_no_guard_line(caplog):
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"data": []}))

    with caplog.at_level(logging.WARNING):
        await wire.fetch_list(REQ, transport=transport)

    assert _lines(caplog) == []
