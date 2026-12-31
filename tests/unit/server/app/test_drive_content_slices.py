"""Several slices of a Drive file in one answer, for a PDF opened by range."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException, Request

from src.server.app import drive as route
from src.server.database.drive.records import Content
from src.server.database.workspace_file_blobs import BlobFetchError
from tests.unit.server.utils.byteranges import slices_of

PDF = bytes(range(256)) * 4
DIGEST = hashlib.sha256(PDF).hexdigest()
_BLOB = "src.server.services.drive.content_bytes.fetch_blob_range"
_HELD = "src.server.services.drive.content_bytes.reads.held_bytes"


async def _content(slices: str | None, *, blob: str | None = "u-1", stored=None, **sent: str):
    """The route's answer over bytes in object storage, or in the database."""
    found = Content("space-1", DIGEST, len(PDF), False, "application/pdf", blob)
    request = Request({
        "type": "http",
        "headers": [(k.replace("_", "-").encode(), v.encode()) for k, v in sent.items()],
    })
    read = AsyncMock(
        side_effect=stored or (lambda _owner, _sha, start, n, **_: PDF[start : start + n])
    )
    with (
        patch.object(route.drive, "open", AsyncMock()),
        patch.object(
            route.drive, "content", AsyncMock(return_value=(SimpleNamespace(name="a.pdf"), found))
        ),
        patch(_HELD if blob is None else _BLOB, read),
    ):
        response = await route.get_content(
            "personal", request, SimpleNamespace(user_id="u-1"), id="e-1", seq=None, slices=slices
        )
        if hasattr(response, "body_iterator"):
            response.body = b"".join([chunk async for chunk in response.body_iterator])
    return response


@pytest.mark.asyncio
@pytest.mark.parametrize("blob", ["u-1", None])
async def test_each_slice_comes_in_a_part_of_one_answer(blob) -> None:
    response = await _content("100-199,0-9,1000-2000", blob=blob, range="bytes=100-199")
    assert slices_of(response) == [
        ("bytes 100-199/1024", PDF[100:200]),
        ("bytes 0-9/1024", PDF[:10]),
        ("bytes 1000-1023/1024", PDF[1000:]),
    ]
    assert response.headers["etag"] == f'"{DIGEST}"'
    assert response.headers["content-security-policy"] == "sandbox; default-src 'none'"


@pytest.mark.asyncio
async def test_the_range_alone_is_answered_where_the_slices_do_not_start_with_it() -> None:
    response = await _content("0-9,20-29", range="bytes=5-9")
    assert (response.status_code, response.body) == (206, PDF[5:10])
    assert response.headers["content-range"] == "bytes 5-9/1024"


@pytest.mark.asyncio
async def test_slices_without_a_range_or_of_another_version_send_the_file_whole() -> None:
    for sent in ({}, {"range": "bytes=0-9", "if_range": '"older"'}):
        response = await _content("0-9,20-29", **sent)
        assert (response.status_code, response.body) == (200, PDF)


@pytest.mark.asyncio
async def test_one_slice_past_the_end_is_416_with_the_size() -> None:
    with pytest.raises(HTTPException) as exc:
        await _content("0-9,1024-1030", range="bytes=0-9")
    assert exc.value.status_code == 416
    assert exc.value.headers["Content-Range"] == "bytes */1024"


@pytest.mark.asyncio
async def test_storage_down_is_503_rather_than_a_cut_answer() -> None:
    with pytest.raises(HTTPException) as exc:
        await _content("0-9,20-29", range="bytes=0-9", stored=BlobFetchError("down"))
    assert exc.value.status_code == 503
