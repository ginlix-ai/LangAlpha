"""Fakes the backup and restore tests share."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from harness.core.sandbox.files import FileOverCap


@pytest.fixture(autouse=True)
def _transfer_mode_from_provider():
    """The mode is read from the environment at import; pin it so a developer's
    .env cannot reroute these through the other path."""
    with (
        patch("src.utils.storage.BLOB_TRANSFER_MODE", "auto"),
        patch("src.utils.storage.STORAGE_PROVIDER", "s3"),
    ):
        yield


def _capped(sb):
    """A capped read: the plain read, refused past the cap it is given."""

    async def read(path, cap):
        data = await sb.adownload_file_bytes(path)
        if data is not None and len(data) > cap(data):
            raise FileOverCap(cap(data))
        return data

    return read


def _rows(db):
    """The manifest rows upserted so far, by path."""
    return {
        r["file_path"]: r
        for call in db["upsert"].await_args_list
        for r in call.args[1]
    }
