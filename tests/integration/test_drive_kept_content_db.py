"""A memo read for a record that names its version, against real PostgreSQL:
the version read stays as it was, whatever the same sitting saves next."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

import dataclasses

import pytest

from src.server.services.drive import service as drive
from tests.integration.drive_helpers import (  # noqa: F401
    LIMITS,
    mark,
    save_text,
    space,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(autouse=True)
def _limits(monkeypatch):
    async def limits(_space, held=None):
        return LIMITS

    monkeypatch.setattr(drive, "limits", limits)


async def test_a_version_an_order_names_is_not_rewritten_by_the_same_sitting(space):
    await save_text(space, "t.md", "one")
    await mark(space, "t.md")
    await save_text(space, "t.md", "two", sitting="turn")

    entry, read = await drive.kept_content(space, "t.md")
    later = await save_text(space, "t.md", "three", sitting="turn")

    assert (entry.head_seq, read.sha256) == (2, "sha-two")
    assert later.head_seq == 3
    assert (await drive.content(space, entry_id=entry.entry_id, seq=2))[1].sha256 == "sha-two"


async def test_a_save_landing_mid_read_does_not_rename_what_was_read(space, monkeypatch):
    await save_text(space, "t.md", "one")
    await mark(space, "t.md")
    content = drive.content

    async def after_a_save(*args, **kwargs):
        await save_text(space, "t.md", "two", sitting="later")
        return await content(*args, **kwargs)

    monkeypatch.setattr(drive, "content", after_a_save)
    entry, read = await drive.kept_content(space, "t.md")
    assert (entry.head_seq, read.sha256) == (1, "sha-one")


async def test_unread_the_sittings_saves_stay_one_version(space):
    await save_text(space, "t.md", "one")
    await mark(space, "t.md")
    await save_text(space, "t.md", "two", sitting="turn")
    assert (await save_text(space, "t.md", "three", sitting="turn")).head_seq == 2


async def test_a_file_that_is_no_memo_and_a_space_only_read_are_left_as_they_are(space):
    await save_text(space, "plain.md", "one")
    entry, _ = await drive.kept_content(space, "plain.md")
    assert entry.memo is None
    await save_text(space, "t.md", "one")
    await mark(space, "t.md")
    readable = dataclasses.replace(space, read_only=True)
    before = (await drive.stat(space, "t.md")).memo
    assert (await drive.kept_content(readable, "t.md"))[1].sha256 == "sha-one"
    assert (await drive.stat(space, "t.md")).memo == before
