"""Files a pack keeps beside its rows: one object per user and content, and
served so a browser runs nothing of it."""

from __future__ import annotations

import hashlib
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from src.server.database.blob_keys import BlobError, pack_file_key
from src.server.services import pack_files

SHA = hashlib.sha256(b"model").hexdigest()


@pytest.fixture
def objects(monkeypatch):
    held: dict[str, bytes] = {}
    upload = MagicMock(side_effect=lambda key, data, **_k: held.update({key: data}) or True)
    monkeypatch.setattr(pack_files, "upload_bytes", upload)
    monkeypatch.setattr(pack_files, "does_object_exist", lambda key: key in held)
    monkeypatch.setattr(pack_files, "get_bytes", held.get)
    return held, upload


@pytest.mark.asyncio
async def test_the_same_bytes_are_stored_once_for_a_user(objects):
    held, upload = objects
    for _ in range(2):
        assert await pack_files.keep_file("finance", "u1", b"model", "text/csv") == SHA
    assert upload.call_count == 1
    assert await pack_files.keep_file("finance", "u2", b"model", "text/csv") == SHA
    assert list(held) == [f"blobs/pack-files/finance/u1/{SHA}", f"blobs/pack-files/finance/u2/{SHA}"]


@pytest.mark.asyncio
async def test_a_store_that_takes_nothing_is_not_a_kept_file(objects):
    _, upload = objects
    upload.side_effect = lambda *_a, **_k: False
    with pytest.raises(pack_files.StoreUnreachable):
        await pack_files.keep_file("finance", "u1", b"model", "text/csv")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mime", "download", "served", "shown"),
    [
        ("application/pdf", False, "application/pdf", "inline"),
        ("application/pdf", True, "application/pdf", "attachment"),
        ("text/html", False, None, "attachment"),
    ],
)
async def test_a_kept_file_is_served_inert(objects, mime, download, served, shown):
    await pack_files.keep_file("finance", "u1", b"model", mime)
    answer = await pack_files.kept_file(
        "finance", "u1", SHA, name="a file", mime_type=mime, download=download
    )
    assert answer.body == b"model"
    assert answer.headers["content-disposition"].startswith(shown)
    if served:
        assert answer.media_type == served
    else:
        assert answer.media_type != mime


@pytest.mark.asyncio
async def test_a_store_that_does_not_answer_is_a_503(objects):
    with pytest.raises(HTTPException) as e:
        await pack_files.kept_file("finance", "u1", SHA, name="a", mime_type="text/csv", download=False)
    assert e.value.status_code == 503


def test_a_key_is_built_only_from_a_pack_a_user_and_a_digest():
    for pack, user, sha in (("../x", "u1", SHA), ("finance", "u/1", SHA), ("finance", "u1", "nope")):
        with pytest.raises(BlobError):
            pack_file_key(pack, user, sha)
