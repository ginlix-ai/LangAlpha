"""How ``thread_page.thread_markdown`` reads a thread to publish it: its
turns in order under its owner's name, a transcript behind its last turn
brought up to date, a running turn left out, a fork's earlier turns from the
sources its publisher still reads, the transcript weighed before it is read,
and the file name it is published as; and ``knowledge.publish`` writing that
page as one file."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.database.thread_transcripts import ListedFile
from src.server.services.drive import knowledge, thread_page
from src.server.services.drive.service import DriveError
from src.server.services.forks.model import BorrowedSegment
from src.server.services.forks.segments import SegmentState
from src.server.services.forks.start import borrowed_files

CAP = 1_000_000


def _file(path: str, data: bytes) -> tuple[str, bytes]:
    return path, data


def _jsonl(*events: dict) -> bytes:
    return "".join(json.dumps(e) + "\n" for e in events).encode()


@pytest.fixture
def thread_reads(monkeypatch):
    """The reads ``thread_markdown`` makes, a finished two-turn thread in a
    personal workspace by default."""
    from src.server.database import thread_transcripts as stored_db
    from src.server.database import user, workspace
    from src.server.database.conversation import queries, threads_read
    from src.server.services import transcripts
    from src.server.services.forks import segments, start

    reads = SimpleNamespace(
        thread={
            "workspace_id": "w1", "current_status": "completed", "title": "",
            "created_at": None, "updated_at": None, "metadata": {},
        },
        files={
            "t1": [
                _file("manifest.json", b"{}"),
                _file("turn-0002.jsonl", _jsonl({"type": "user", "text": "second"})),
                _file("turn-0001.jsonl", _jsonl({"type": "user", "text": "first"})),
            ]
        },
        fingerprint="fp",
        behind=[],
        export=AsyncMock(),
        ancestors=(),
        states={},
        queries={},
        read_content=[],
    )

    def listed(thread_id, path, data):
        return ListedFile(thread_id, thread_id[:8], path, "0" * 64, len(data), "u1")

    async def files(thread_id):
        found = sorted(reads.files.get(thread_id, []))
        return [listed(thread_id, path, data) for path, data in found]

    async def contents(asked):
        held = {
            listed(t, path, data): data for t, found in reads.files.items() for path, data in found
        }
        reads.read_content.extend(sorted({f.thread_id for f in asked}))
        return {f: held[f] for f in asked}

    monkeypatch.setattr(threads_read, "get_thread_by_id", AsyncMock(side_effect=lambda _: reads.thread))
    monkeypatch.setattr(stored_db, "own_agent_files", files)
    monkeypatch.setattr(stored_db, "load_transcript_contents", contents)
    monkeypatch.setattr(
        stored_db, "thread_checkpoint",
        AsyncMock(return_value=SimpleNamespace(checkpoint_id="cp", workspace_id="w1", fork=None)),
    )
    monkeypatch.setattr(
        stored_db, "load_stored",
        AsyncMock(side_effect=lambda *_: {"t1": {"": SimpleNamespace(fingerprint=reads.fingerprint)}}),
    )
    monkeypatch.setattr(transcripts, "behind_in_store", AsyncMock(side_effect=lambda _: reads.behind))
    monkeypatch.setattr(transcripts, "export_thread", reads.export)
    monkeypatch.setattr(workspace, "get_workspace", AsyncMock(return_value={"user_id": "u1", "name": "Semis"}))
    monkeypatch.setattr(user, "get_user", AsyncMock(return_value={"name": "Alice Wu", "email": "a@x.io"}))
    monkeypatch.setattr(
        queries, "get_queries_for_thread",
        AsyncMock(side_effect=lambda t: (reads.queries.get(t, []), 0)),
    )
    monkeypatch.setattr(
        start.ThreadStart, "of",
        classmethod(
            lambda cls, _: SimpleNamespace(
                borrowed=borrowed_files(reads.ancestors), ancestors=reads.ancestors
            )
        ),
    )

    async def states(ancestors, *, reader=None):
        assert reader == "u1"
        through = {s.thread_id: s.through_turn for s in ancestors}
        return {
            t: s if isinstance(s, SegmentState)
            else SegmentState(s, through[t] if s in ("shown", "changed") else None)
            for t, s in reads.states.items()
        }

    monkeypatch.setattr(segments, "segment_states", states)
    return reads


@pytest.mark.asyncio
async def test_a_thread_reads_its_turns_in_order_under_the_owners_name(thread_reads):
    title, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert title == "first"
    assert "Semis" in markdown and markdown.index("first") < markdown.index("second")
    assert "**Alice Wu**" in markdown
    thread_reads.export.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_transcript_behind_its_last_turn_is_brought_up_to_date_first(thread_reads):
    thread_reads.behind = [SimpleNamespace(agents={""})]

    async def caught_up(*_):
        thread_reads.behind = []

    thread_reads.export.side_effect = caught_up
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    thread_reads.export.assert_awaited_once_with("w1", "t1")
    assert "not included" not in markdown


@pytest.mark.asyncio
async def test_a_transcript_still_behind_publishes_what_it_has_and_says_so(thread_reads):
    thread_reads.behind = [SimpleNamespace(agents={""})]
    thread_reads.export.side_effect = RuntimeError("checkpointer down")
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "first" in markdown and "The newest turn was not saved yet" in markdown


@pytest.mark.asyncio
async def test_a_running_turn_saved_live_mid_turn_is_left_out(thread_reads):
    from src.server.database.thread_transcripts import LIVE_FINGERPRINT

    thread_reads.thread["current_status"] = "in_progress"
    thread_reads.fingerprint = LIVE_FINGERPRINT
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "first" in markdown and "second" not in markdown
    assert "A turn was still running" in markdown


@pytest.mark.asyncio
async def test_a_thread_with_no_finished_turn_is_not_ready(thread_reads):
    thread_reads.files = {}
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert refused.value.code == "not_ready"


def _segment(thread_id: str, first: int, through: int, runs_through: int) -> BorrowedSegment:
    return BorrowedSegment(
        thread_id=thread_id, first_turn=first, through_turn=through,
        response_id="r", run_horizon=1, runs_through=runs_through,
    )


def _forked(reads) -> None:
    reads.ancestors = (_segment("t0", 0, 0, 1),)
    reads.files = {
        "t1": [
            _file("manifest.json", b"{}"),
            _file("turn-0002.jsonl", _jsonl({"type": "user", "text": "after the fork"})),
        ],
        "t0": [
            _file("turn-0001.jsonl", _jsonl({"type": "user", "text": "before the fork"})),
            _file("turn-0002.jsonl", _jsonl({"type": "user", "text": "the source's own later turn"})),
        ],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["shown", "changed"])
async def test_a_forks_earlier_turns_come_from_a_source_its_publisher_reads(thread_reads, state):
    _forked(thread_reads)
    thread_reads.states = {"t0": state}
    _, markdown, threads = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert markdown.index("before the fork") < markdown.index("after the fork")
    assert "later turn" not in markdown and "not included" not in markdown
    # The source is recorded with the fork, so its going private takes the page down.
    assert threads == ["t0", "t1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["unavailable", "deleted"])
async def test_a_source_the_publisher_no_longer_reads_is_left_out_unread(thread_reads, state):
    _forked(thread_reads)
    thread_reads.states = {"t0": state}
    _, markdown, threads = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "before the fork" not in markdown and "after the fork" in markdown
    assert "t0" not in thread_reads.read_content
    assert threads == ["t1"]


@pytest.mark.asyncio
async def test_a_source_edited_since_the_fork_shows_only_the_turns_it_still_holds(thread_reads):
    # The fork borrowed turns 0 to 2 (files 1 to 3); an edit at turn 1 since
    # rewrote files 2 and 3 with turns the fork never had.
    thread_reads.ancestors = (_segment("t0", 0, 2, 3),)
    thread_reads.states = {"t0": SegmentState("changed", 0)}
    thread_reads.files = {
        "t1": [_file("turn-0004.jsonl", _jsonl({"type": "user", "text": "after the fork"}))],
        "t0": [
            _file("turn-0001.jsonl", _jsonl({"type": "user", "text": "kept turn"})),
            _file("turn-0002.jsonl", _jsonl({"type": "user", "text": "edited question"})),
            _file("turn-0003.jsonl", _jsonl({"type": "assistant", "text": "regenerated answer"})),
        ],
    }
    _, markdown, threads = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert markdown.index("kept turn") < markdown.index("after the fork")
    assert "edited question" not in markdown and "regenerated answer" not in markdown
    assert "The turns before this thread was forked are not included." in markdown
    assert threads == ["t0", "t1"]


@pytest.mark.asyncio
async def test_a_changed_source_whose_files_do_not_number_its_turns_is_left_out(thread_reads):
    # Three turns in two files: which file the kept turn ended in is unknown.
    thread_reads.ancestors = (_segment("t0", 0, 2, 2),)
    thread_reads.states = {"t0": SegmentState("changed", 0)}
    thread_reads.files = {
        "t1": [_file("turn-0003.jsonl", _jsonl({"type": "user", "text": "after the fork"}))],
        "t0": [
            _file("turn-0001.jsonl", _jsonl({"type": "user", "text": "kept turn"})),
            _file("turn-0002.jsonl", _jsonl({"type": "user", "text": "edited question"})),
        ],
    }
    _, markdown, threads = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "kept turn" not in markdown and "edited question" not in markdown
    assert "not included" in markdown and threads == ["t1"]


@pytest.mark.asyncio
async def test_a_sources_server_posted_turns_read_as_notices_not_the_persons_words(thread_reads):
    _forked(thread_reads)
    thread_reads.states = {"t0": "shown"}
    thread_reads.queries = {"t0": [{"type": "wakeup", "content": "before the fork"}]}
    title, _, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert title == "after the fork"


@pytest.mark.asyncio
async def test_a_transcript_past_its_bound_is_refused_before_any_byte_is_read(thread_reads):
    # The transcript's bound is the page's times _TRANSCRIPT_PER_PAGE: 8 here.
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=1)
    assert refused.value.code == "too_large" and refused.value.details == {"max_bytes": 1}
    assert thread_reads.read_content == []


@pytest.mark.asyncio
async def test_a_transcript_heavier_than_the_page_publishes_when_its_page_fits(thread_reads):
    # Tool output the page leaves out: the files weigh far more than the page.
    result = {"type": "tool_result", "content": "x" * 3_000}
    thread_reads.files["t1"].append(
        _file("turn-0003.jsonl", _jsonl({"type": "user", "text": "third"}, result))
    )
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=2_000)
    assert "third" in markdown and "x" * 100 not in markdown


@pytest.mark.asyncio
async def test_a_page_past_the_cap_is_refused_once_rendered(thread_reads):
    thread_reads.files["t1"].append(
        _file("turn-0003.jsonl", _jsonl({"type": "user", "text": "y" * 300}))
    )
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=200)
    assert refused.value.code == "too_large" and refused.value.details == {"max_bytes": 200}


@pytest.mark.parametrize(
    ("title", "name"),
    [("Q3 review", "Q3 review.md"), ("a/b\\c", "a-b-c.md"), ("  ..  ", "Thread.md")],
)
def test_a_thread_is_published_under_its_title(title, name):
    assert thread_page.thread_file_name(title) == name


def test_a_long_title_makes_a_file_name_of_at_most_255_bytes():
    name = thread_page.thread_file_name("研" * 100)
    assert name.endswith(".md") and len(name.encode()) <= 255
    assert name.removesuffix(".md") == "研" * 84


@pytest.fixture
def publishing(monkeypatch):
    """What a thread's publish writes, the knowledge base holding nothing."""
    from src.server.services.drive import content_bytes

    written = SimpleNamespace(retained=[], published=[], recorded=[], activity=[])
    tx = SimpleNamespace(live=AsyncMock(return_value=None))

    async def retain(ref, *, data, blob_user_id):
        written.retained.append((ref, data))

    tx.retain = retain

    @asynccontextmanager
    async def changing(space, bounds=None, *, publishing=False):
        assert publishing
        yield tx

    async def publish_bytes(_tx, path, ref, actor, *, root_id=None):
        written.published.append((path, root_id))
        return SimpleNamespace(root=SimpleNamespace(entry_id="kb-1"), produced={"kb-1": 1})

    async def record(_tx, **row):
        written.recorded.append(row)
        return {"title": row["title"]}

    monkeypatch.setattr(
        knowledge.drive, "limits",
        AsyncMock(return_value=SimpleNamespace(max_request_bytes=CAP, too_large=lambda *_: None)),
    )
    monkeypatch.setattr(knowledge.drive, "changing", changing)
    monkeypatch.setattr(knowledge, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(content_bytes, "upload", AsyncMock(side_effect=AssertionError("stored")))
    monkeypatch.setattr(knowledge.publishing, "publish_bytes", publish_bytes)
    monkeypatch.setattr(knowledge.publications, "record", record)
    # The thread still stands under the publish's lock (``publications.hold_threads``).
    monkeypatch.setattr(
        knowledge.publications, "hold_threads",
        AsyncMock(return_value={"t1": {"live": True, "reached": True, "kept_in": False}}),
    )
    monkeypatch.setattr(
        knowledge.activity, "record", lambda *a, **k: written.activity.append(a[1])
    )
    return written


@pytest.mark.asyncio
async def test_publishing_a_thread_writes_its_markdown_as_title_md(thread_reads, publishing):
    from tests.unit.server.services.drive.test_knowledge import ACTOR, KB_ALPHA

    source = knowledge.ThreadSource("t1", thread_reads.thread)
    done = await knowledge.publish(KB_ALPHA, ACTOR, source)
    assert (done.root_entry_id, done.created) == ("kb-1", True)
    assert publishing.published == [("first.md", None)]
    ((_, data),) = publishing.retained
    assert data.decode().startswith("# first\n\nSemis\n\n")
    (row,) = publishing.recorded
    assert row["title"] == "first"
    assert row["source"] == {
        "source_kind": "thread", "source_thread_id": "t1", "source_thread_ids": ["t1"],
    }
    assert publishing.activity == [knowledge.Action.KNOWLEDGE_PUBLISHED]


@pytest.mark.asyncio
async def test_an_update_the_caller_may_not_make_is_refused_before_rendering(
    thread_reads, monkeypatch
):
    from tests.unit.server.services.drive.test_knowledge import ACTOR, KB_ALPHA

    render = AsyncMock()
    monkeypatch.setattr(thread_page, "thread_markdown", render)
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(
            KB_ALPHA, ACTOR, knowledge.ThreadSource("t1", thread_reads.thread),
            update=[{"publisher_id": "someone-else"}],
        )
    assert refused.value.code == "forbidden"
    render.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_saved_again_since_it_was_weighed_is_not_read_in_its_new_size(
    thread_reads, monkeypatch
):
    # Its row holds other bytes now and no blob holds the ones weighed: the
    # publish is refused rather than reading bytes it never weighed.
    from src.server.database import thread_transcripts as stored_db
    from src.server.database import workspace_file_blobs

    async def changed(asked):
        return {}

    async def no_blob(user_id, sha256):
        raise workspace_file_blobs.BlobFetchError("gone")

    monkeypatch.setattr(stored_db, "load_transcript_contents", changed)
    monkeypatch.setattr(workspace_file_blobs, "fetch_blob", no_blob)
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert refused.value.code == "unavailable"
