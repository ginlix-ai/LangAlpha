"""The Drive name a former memo takes: the name it was uploaded with where
the Drive takes it, its store key where it does not."""

from __future__ import annotations

import pytest

from src.server.services.drive import former_memos


@pytest.mark.parametrize(
    ("row", "name"),
    [
        ({"original_filename": "Q3 notes.md"}, "Q3 notes.md"),
        ({"original_filename": "C:\\Users\\lee\\deck.pdf"}, "deck.pdf"),
        ({"original_filename": "a/b/../thesis.md"}, "thesis.md"),
        ({"original_filename": " tab\there.md "}, "tabhere.md"),
        ({"original_filename": ".."}, "the-key.md"),
        ({"original_filename": "x" * 300 + ".md"}, "the-key.md"),
        ({}, "the-key.md"),
        ({"original_filename": "scan", "mime_type": "application/pdf"}, "scan.pdf"),
        ({"original_filename": "Scan.PDF", "mime_type": "application/pdf"}, "Scan.PDF"),
    ],
)
def test_the_name_a_memo_takes(row, name):
    assert former_memos.file_name("the-key.md", row) == name


@pytest.mark.parametrize(
    ("row", "note"),
    [
        ({"created_at": "2026-03-02T09:30:00+00:00"}, "Moved from your memos. Uploaded 2 Mar 2026."),
        (
            {"created_at": "2026-03-12T09:30:00+00:00", "source_kind": "sandbox"},
            "Moved from your memos. Saved from a workspace file 12 Mar 2026.",
        ),
        ({"created_at": "not a date"}, "Moved from your memos."),
        ({}, "Moved from your memos."),
    ],
)
def test_the_note_on_its_first_version(row, note):
    assert former_memos._note(row) == note
