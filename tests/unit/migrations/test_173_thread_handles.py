"""173's one-time backfill, pinned.

It carries a frozen copy of the handle rules as of this revision: the slug of
a title, the placeholder rule (untitled, still titled by its first message,
a fork still showing its lineage title), the first-message stamp, the number
draw and the app's advisory key. Here the copy is held to the live rules on
the same inputs, so the threads the backfill named look as if ``issue`` had
named them. The copy is not meant to follow later changes: when the live
rules change, pin this copy's outputs here instead of editing the copy.
"""

from __future__ import annotations

import importlib.util
import re
import uuid
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.server.database.sql_fences import advisory_key
from src.server.services import thread_handles as live
from src.server.utils.thread_stamp import stamped_title

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _load():
    spec = importlib.util.spec_from_file_location(
        "migration_173", _VERSIONS / "173_thread_handles.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def frozen():
    return _load()


def test_it_follows_172(frozen):
    assert (frozen.revision, frozen.down_revision) == ("173", "172")


_QUOTE = '<quote source="Analyst\'s response">Revenue grew</quote>'
_CHIP = "\n<details>\n<summary>[From chart]</summary>\n\nbody\n</details>"
_FIRST_QUERIES = [
    "What drives NVDA gross margins this year?",
    "  plain\nwords  " + "x" * 400,
    _QUOTE,
    f"{_QUOTE}\n<reply>by how much?</reply> and why",
    f"{_QUOTE}\n<reply>please expl",
    f"{_QUOTE}\n<rep",
    f"{_QUOTE}{_CHIP}",
    f"{_QUOTE} why{_CHIP}",
    '<quote source="Analyst">' + "word " * 5000 + "</quote>",
    '<quote source="x">see\n<details>\n<summary>a</summary></quote> why',
    f"{_QUOTE} what does <details> do",
    f"{_QUOTE} and\n```html\n<details>\n<summary>[example]</summary>\n\nbody\n</details>\n```\nWhy?",
    'what is\n```html\n<quote source="x">foo</quote>\n```\nfor?',
    '<quote source="a"></quote>' + _QUOTE,
    "宁德时代毛利率",
    "",
]

_TITLES = [
    "What drives NVDA gross margins this year?",
    "HBM pricing note for hbm.md",
    "NVDA Gross Margins",
    "q3-2026-earnings",
    "one two three four",
    "semiconductor-supply-chain",
    "a" * 30,
    "café",
    "早盘简报",
    "2026",
    "thread",
    "Thread 2026",
    # An automation's pre-created title.
    "Morning brief \u2014 2026-12-13",
    "   ",
    "",
    None,
]


@pytest.mark.parametrize("first_query", _FIRST_QUERIES)
def test_the_frozen_stamp_matches_the_live_one(frozen, first_query):
    assert frozen._stamped_title(first_query) == stamped_title(first_query)


@pytest.mark.parametrize("title", _TITLES)
def test_the_frozen_slug_matches_the_live_one(frozen, title):
    assert frozen._slug_title(title) == live.slug_title(title)
    assert frozen._clean_words(title) == live.clean_words(title)


def _rows():
    for title in _TITLES:
        yield {"title": title}
        yield {"title": title, "fork_title": title}
        yield {"title": title, "fork_title": "another title"}
    for query in _FIRST_QUERIES:
        yield {"title": stamped_title(query), "first_query": query}
        yield {"title": "A title of its own", "first_query": query}


@pytest.mark.parametrize("row", list(_rows()))
def test_the_frozen_words_rule_matches_the_live_one(frozen, row):
    assert frozen.words_for(row.get("title"), row.get("first_query"), row.get("fork_title")) == (
        live.words_for(row)
    )


def test_the_frozen_draw_has_the_live_shape(frozen):
    for attempt, digits in ((0, 4), (5, 4), (6, 5), (9, 5), (10, 6), (11, 6)):
        handle = frozen.draw("nvda-margins", attempt)
        assert live.HANDLE_PATTERN.match(handle)
        assert re.fullmatch(rf"nvda-margins-[1-9][0-9]{{{digits - 1}}}", handle)
        assert len(frozen._number(attempt)) == len(live._number(attempt))
    assert frozen.draw(None, 0).startswith(f"{live.PLACEHOLDER_WORDS}-")
    assert frozen._MAX_DRAWS == live.db.MAX_DRAWS


def test_the_frozen_lock_is_the_apps(frozen):
    thread_id = str(uuid.uuid4())
    assert frozen._lock_key(thread_id) == advisory_key("THREAD_HANDLE", thread_id)


def test_the_upgrade_backfills_outside_the_schema_transaction(frozen, monkeypatch):
    op = MagicMock()
    monkeypatch.setattr(frozen, "op", op)
    called = MagicMock()
    monkeypatch.setattr(frozen, "backfill", called)
    frozen.upgrade()
    op.get_context.return_value.autocommit_block.assert_called_once()
    called.assert_called_once_with(op.get_bind.return_value)


class _Refused(Exception):
    def __init__(self, sqlstate):
        self.sqlstate = sqlstate


def _failing(sqlstate, times):
    from sqlalchemy.exc import DBAPIError

    calls = []

    def run():
        calls.append(1)
        if len(calls) <= times:
            raise DBAPIError("stmt", {}, _Refused(sqlstate))
        return "written"

    return run, calls


@pytest.mark.parametrize("sqlstate", ["55P03", "40P01"], ids=["lock-timeout", "deadlock"])
def test_a_batch_that_timed_out_on_a_lock_or_deadlocked_is_tried_again_a_bounded_number_of_times(
    frozen, monkeypatch, sqlstate
):
    from sqlalchemy.exc import DBAPIError

    monkeypatch.setattr(frozen.time, "sleep", lambda _s: None)
    run, calls = _failing(sqlstate, frozen._LOCK_TRIES - 1)
    assert frozen._retried(run) == "written"
    assert len(calls) == frozen._LOCK_TRIES

    run, calls = _failing(sqlstate, frozen._LOCK_TRIES)
    with pytest.raises(DBAPIError):
        frozen._retried(run)
    assert len(calls) == frozen._LOCK_TRIES

    # Any other error, the statement timeout included, fails at once.
    run, calls = _failing("57014", 1)
    with pytest.raises(DBAPIError):
        frozen._retried(run)
    assert len(calls) == 1
