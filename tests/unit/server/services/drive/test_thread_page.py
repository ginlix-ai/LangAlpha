"""How ``thread_page.thread_markdown`` reads a thread to publish it: its
turns in order under its owner's name, a transcript behind its last turn
brought up to date, a running turn left out, a fork's earlier turns from the
sources its publisher still reads, the transcript weighed before it is read,
and the file name it is published as; and ``knowledge.publish`` writing that
page as one file."""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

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
async def test_a_turn_begun_while_the_transcript_caught_up_is_left_out(thread_reads):
    from src.server.database.thread_transcripts import LIVE_FINGERPRINT

    thread_reads.behind = [SimpleNamespace(agents={""})]

    async def caught_up_as_a_turn_began(*_):
        thread_reads.behind = []
        thread_reads.thread["current_status"] = "in_progress"
        thread_reads.fingerprint = LIVE_FINGERPRINT

    thread_reads.export.side_effect = caught_up_as_a_turn_began
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "first" in markdown and "second" not in markdown


@pytest.mark.asyncio
async def test_a_turn_that_ends_while_its_files_are_read_refuses_the_page(
    thread_reads, monkeypatch
):
    from src.server.database import thread_transcripts as stored_db
    from src.server.database.thread_transcripts import LIVE_FINGERPRINT

    thread_reads.thread["current_status"] = "in_progress"
    thread_reads.fingerprint = LIVE_FINGERPRINT
    read = stored_db.load_transcript_contents

    async def ended_meanwhile(asked):
        thread_reads.thread["current_status"] = "completed"
        thread_reads.fingerprint = "fp"
        return await read(asked)

    monkeypatch.setattr(stored_db, "load_transcript_contents", ended_meanwhile)
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert refused.value.code == "changed"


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
async def test_a_source_changed_while_its_files_were_listed_refuses_the_page(
    thread_reads, monkeypatch
):
    from src.server.services.forks import segments

    _forked(thread_reads)
    answers = iter([SegmentState("shown", 0), SegmentState("changed", None)])

    async def states(ancestors, *, reader=None):
        return {"t0": next(answers)}

    monkeypatch.setattr(segments, "segment_states", states)
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert refused.value.code == "changed"
    assert "t0" not in thread_reads.read_content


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
    posted = {"type": "wakeup", "content": "before the fork"}
    thread_reads.queries = {"t0": [{**posted, "turn_index": 0}]}
    title, _, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert title == "after the fork"
    # One sent there after the fork says nothing of the turns it shows.
    thread_reads.queries = {"t0": [{**posted, "turn_index": 1}]}
    title, _, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert title == "before the fork"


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
async def test_the_weighed_transcript_is_held_in_the_workers_budget_while_it_is_read_and_rendered(
    thread_reads, monkeypatch
):
    from src.server.database import thread_transcripts as stored_db
    from src.server.services.drive import content_bytes

    log: list = []

    @asynccontextmanager
    async def holding(size):
        log.append(("hold", size))
        yield
        log.append(("release",))

    read, render = stored_db.load_transcript_contents, thread_page.page.render_thread

    async def reading(files):
        log.append(("read",))
        return await read(files)

    def rendering(*args):
        log.append(("render",))
        return render(*args)

    monkeypatch.setattr(content_bytes, "holding", holding)
    monkeypatch.setattr(stored_db, "load_transcript_contents", reading)
    monkeypatch.setattr(thread_page.page, "render_thread", rendering)
    await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    weight = sum(len(data) for path, data in thread_reads.files["t1"] if path.startswith("turn-"))
    assert log == [("hold", weight), ("read",), ("render",), ("release",)]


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
        top = SimpleNamespace(entry_id="kb-1", path=path, kind="file", is_memo=False)
        return SimpleNamespace(root=top, produced={"kb-1": 1})

    async def record(_tx, **row):
        written.recorded.append(row)
        return {"title": row["title"]}

    monkeypatch.setattr(
        knowledge.drive, "limits",
        AsyncMock(return_value=SimpleNamespace(max_request_bytes=CAP, too_large=lambda *_: None)),
    )
    monkeypatch.setattr(knowledge.drive, "changing", changing)
    monkeypatch.setattr(knowledge._bytes, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(content_bytes, "upload", AsyncMock(side_effect=AssertionError("stored")))
    monkeypatch.setattr(knowledge.publishing, "publish_bytes", publish_bytes)
    monkeypatch.setattr(knowledge.publications, "record", record)
    # The thread still stands under the publish's lock (``publications.hold_threads``).
    monkeypatch.setattr(
        knowledge.publications, "hold_threads",
        AsyncMock(return_value={
            "t1": {
                "live": True, "reached": True, "kept_in": False, "rule": None, "shared_at": None,
            },
        }),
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


@pytest.fixture
def manager_rule(publishing, monkeypatch):
    """A thread whose shared workspace lets only managers publish, ``m-1``
    its listed manager, and the auth service's word on the publisher, which
    turns to ``after`` while the page renders. Counts the commit's
    transactions and the auth service's reads."""
    from src.server.services.shared_workspaces import share_out

    state = SimpleNamespace(
        rule=share_out.MANAGERS, managers=["m-1"], runs=0, asked=0,
        team_admin=False, inactive=frozenset(), after={},
    )
    held = knowledge.drive.changing

    @asynccontextmanager
    async def changing(*args, **kwargs):
        state.runs += 1
        async with held(*args, **kwargs) as tx:
            yield tx

    async def hold_threads(_tx, ids, publisher):
        return {"t1": {
            "live": True, "reached": True, "kept_in": False, "shared_at": None,
            "rule": state.rule, "managers": state.managers,
        }}

    async def render(*_args, **_kwargs):
        for name, value in state.after.items():
            setattr(state, name, value)
        return thread_page.ThreadPage("Memo", "# Memo\n", ["t1"])

    async def reached(thread_id, caller):
        state.asked += 1
        return SimpleNamespace(shared=SimpleNamespace(team_admin=state.team_admin))

    monkeypatch.setattr(knowledge.drive, "changing", changing)
    monkeypatch.setattr(knowledge.publications, "hold_threads", hold_threads)
    monkeypatch.setattr(thread_page, "thread_markdown", render)
    monkeypatch.setattr(knowledge, "thread_access", reached)
    async def inactive(shared, *, recheck=False):
        # The commit's say is the auth service's word now, not the cache's.
        assert recheck is True
        return state.inactive

    monkeypatch.setattr(knowledge, "team_now", AsyncMock(side_effect=lambda shared: shared))
    monkeypatch.setattr(knowledge, "inactive_managers", inactive)
    return state


async def _publish_t1():
    from tests.unit.server.services.drive.test_knowledge import ACTOR, KB_ALPHA

    return await knowledge.publish(KB_ALPHA, ACTOR, knowledge.ThreadSource("t1", {}, {"t1": None}))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "before",
    [
        # A team admin demoted while the page renders.
        {"team_admin": True},
        # The only listed manager inactive, reactivated while it renders.
        {"inactive": frozenset({"m-1"})},
    ],
)
async def test_the_auth_services_word_a_publish_rests_on_is_read_after_its_render(
    manager_rule, publishing, before
):
    for name, value in before.items():
        setattr(manager_rule, name, value)
    manager_rule.after = {"team_admin": False, "inactive": frozenset()}
    with pytest.raises(HTTPException) as refused:
        await _publish_t1()
    assert refused.value.detail["type"] == "share_out_managers_only"
    assert publishing.recorded == [] and publishing.published == []
    assert (manager_rule.runs, manager_rule.asked) == (2, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "now",
    [{"team_admin": True}, {"inactive": frozenset({"m-1"})}],
)
async def test_a_publish_the_auth_services_word_still_allows_commits_on_its_second_run(
    manager_rule, publishing, now
):
    manager_rule.after = now
    done = await _publish_t1()
    assert done.created and len(publishing.recorded) == 1
    assert (manager_rule.runs, manager_rule.asked) == (2, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rule", "managers"),
    [
        ("managers", ["user-1"]),  # listed under the lock
        ("managers", []),  # none listed: any member acts as one
        ("members", ["m-1"]),
        (None, ["m-1"]),
    ],
)
async def test_a_publish_the_listed_managers_settle_never_asks_the_auth_service(
    manager_rule, publishing, rule, managers
):
    manager_rule.rule, manager_rule.managers = rule, managers
    done = await _publish_t1()
    assert done.created and len(publishing.recorded) == 1
    assert (manager_rule.runs, manager_rule.asked) == (1, 0)


@pytest.mark.asyncio
async def test_the_auth_services_word_on_a_thread_no_longer_reached_refuses_it(monkeypatch):
    monkeypatch.setattr(
        knowledge, "thread_access", AsyncMock(side_effect=HTTPException(status_code=404))
    )
    with pytest.raises(DriveError) as refused:
        await knowledge.manager_say("t1", "user-1")
    assert refused.value.code == "not_found"
    monkeypatch.setattr(
        knowledge, "thread_access", AsyncMock(return_value=SimpleNamespace(shared=None))
    )
    assert await knowledge.manager_say("t1", "user-1") == knowledge.ManagerSay()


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
    from src.server.services import transcript_files

    monkeypatch.setattr(stored_db, "load_transcript_contents", AsyncMock(return_value={}))
    monkeypatch.setattr(transcript_files, "get_signed_url", lambda *_: None)
    with pytest.raises(DriveError) as refused:
        await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert refused.value.code == "unavailable"


@pytest.mark.asyncio
async def test_an_owner_with_no_name_is_not_shown_by_their_email(thread_reads, monkeypatch):
    from src.server.database import user

    monkeypatch.setattr(
        user, "get_user", AsyncMock(return_value={"name": "", "email": "alice.wu@x.io"})
    )
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "alice.wu" not in markdown and "**User**" in markdown


@pytest.mark.asyncio
async def test_turn_files_past_9999_are_read_in_turn_order(thread_reads):
    thread_reads.files = {
        "t1": [
            _file("turn-10000.jsonl", _jsonl({"type": "user", "text": "tenth"})),
            _file("turn-9999.jsonl", _jsonl({"type": "user", "text": "ninth"})),
        ]
    }
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert markdown.index("ninth") < markdown.index("tenth")


@pytest.mark.asyncio
async def test_a_forks_borrowed_files_are_picked_by_number_across_9999(thread_reads):
    # t9's span is files 9999 to 10000; as text "turn-10000" sorts before "turn-9999".
    thread_reads.ancestors = (_segment("t0", 0, 0, 9998), _segment("t9", 1, 1, 10000))
    thread_reads.states = {"t0": "shown", "t9": "shown"}
    thread_reads.files = {
        "t1": [_file("turn-10001.jsonl", _jsonl({"type": "user", "text": "after the fork"}))],
        "t0": [_file("turn-0001.jsonl", _jsonl({"type": "user", "text": "zeroth"}))],
        "t9": [
            _file("turn-9998.jsonl", _jsonl({"type": "user", "text": "eighth"})),
            _file("turn-9999.jsonl", _jsonl({"type": "user", "text": "ninth"})),
            _file("turn-10000.jsonl", _jsonl({"type": "user", "text": "tenth"})),
            _file("turn-10001.jsonl", _jsonl({"type": "user", "text": "beyond"})),
        ],
    }
    _, markdown, _ = await thread_page.thread_markdown("t1", "u1", max_bytes=CAP)
    assert "eighth" not in markdown and "beyond" not in markdown
    assert markdown.index("ninth") < markdown.index("tenth") < markdown.index("after the fork")


@pytest.fixture
def hold_log(monkeypatch):
    from src.server.services.drive import content_bytes

    log: list = []

    @asynccontextmanager
    async def holding(size):
        log.append(("hold", size))
        try:
            yield
        finally:
            log.append(("release",))

    monkeypatch.setattr(content_bytes, "holding", holding)
    return log


def test_signed_transcript_uses_storage_ca(monkeypatch):
    import ssl

    import boto3
    from botocore.httpsession import get_cert_path

    from src.server.services import transcript_files as files

    monkeypatch.setattr(files, "get_provider_id", lambda: "s3")
    monkeypatch.setattr(files, "get_signed_url", lambda *_: "https://store.invalid/file")
    monkeypatch.setattr(boto3, "DEFAULT_SESSION", boto3.Session())
    monkeypatch.setenv("AWS_CA_BUNDLE", get_cert_path(True))
    _, _, context = files._signed_request("file")
    assert context is files._verified_context(get_cert_path(True))
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    monkeypatch.setattr(files, "get_provider_id", lambda: "oss")
    assert files._signed_request("file")[2] is True


@pytest.mark.asyncio
async def test_numbered_read_drops_queued_parser_at_deadline(hold_log, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from src.server.services import transcript_output as output

    file = ListedFile("t1", "t1", "turn-0001.jsonl", "a" * 64, 1, "u1")
    monkeypatch.setattr(output, "read_turn_files", AsyncMock(return_value=[b"x"]))
    monkeypatch.setattr(output, "_dialogue", lambda *_: hold_log.append(("parsed",)))
    monkeypatch.setattr(output, "_READ_SECONDS", 0.1)
    loop = asyncio.get_running_loop()
    submit = loop.run_in_executor
    release = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(release.wait, 3)
        monkeypatch.setattr(loop, "run_in_executor", lambda _, fn: submit(pool, fn))
        try:
            async with asyncio.timeout(2):
                with pytest.raises(HTTPException) as exc:
                    await output._read_prefix(1, [file])
                assert exc.value.status_code == 503
        finally:
            release.set()
    assert hold_log == [("hold", 1), ("release",)]


@pytest.mark.asyncio
async def test_numbered_read_keeps_active_parser_bytes_until_exit(hold_log, monkeypatch):
    from src.server.services import transcript_output as output

    file = ListedFile("t1", "t1", "turn-0001.jsonl", "a" * 64, 1, "u1")
    started, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def parse(*_):
        loop.call_soon_threadsafe(started.set)
        release.wait(3)
        hold_log.append(("parsed",))
        return ["Turn 1"]

    monkeypatch.setattr(output, "read_turn_files", AsyncMock(return_value=[b"x"]))
    monkeypatch.setattr(output, "_dialogue", parse)
    task = asyncio.create_task(output._read_prefix(1, [file]))
    try:
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        await asyncio.sleep(0)
        assert hold_log == [("hold", 1)]
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert hold_log == [("hold", 1), ("parsed",), ("release",)]


@pytest.mark.asyncio
@pytest.mark.enable_socket  # loopback only
async def test_transcript_download_closes_a_partial_body_at_the_deadline(monkeypatch):
    from src.server.services import transcript_files as files
    from src.server.database.workspace_file_blobs import BlobFetchError

    data = b"test"
    file = ListedFile("t1", "t1", "turn-0001.jsonl", hashlib.sha256(data).hexdigest(), 4, "u1")
    closed = asyncio.Event()
    requests = []

    async def serve(reader, writer):
        try:
            request = await reader.readuntil(b"\r\n\r\n")
            requests.append(request.split()[1])
            if requests == [b"/ok"]:
                writer.write(b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                return
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n")
            if b"GET /partial " in request:
                writer.write(data[:1])
                await reader.read()
                closed.set()
            else:
                valid = request.startswith((b"GET /ok ", b"GET http://store.invalid/ok?sig=a%2Fb "))
                writer.write(data if valid else b"oops")
        finally:
            writer.close()

    monkeypatch.setattr(files.stored_db, "load_transcript_contents", AsyncMock(side_effect=lambda _: {}))
    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        origin = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        monkeypatch.setenv("http_proxy", origin)
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        monkeypatch.setattr(files, "get_signed_url", lambda *_: "http://store.invalid/ok?sig=a%2Fb")
        assert await files.read_turn_files([file]) == [data]
        requests.clear()
        monkeypatch.setattr(files.random, "uniform", lambda *_: 0)
        monkeypatch.setattr(files, "get_signed_url", lambda *_: f"{origin}/ok")
        assert await files.read_turn_files([file]) == [data]
        assert requests == [b"/ok", b"/ok"]
        monkeypatch.setattr(files, "get_signed_url", lambda *_: f"{origin}/corrupt")
        with pytest.raises(BlobFetchError):
            await files.read_turn_files([file])
        assert requests.count(b"/corrupt") == 1
        monkeypatch.setattr(files, "get_signed_url", lambda *_: f"{origin}/partial")
        monkeypatch.setattr(files, "_DOWNLOAD_SECONDS", 0.5)
        async with asyncio.timeout(3):
            with pytest.raises(BlobFetchError):
                await files.read_turn_files([file])
            await closed.wait()


@pytest.mark.asyncio
async def test_numbered_read_keeps_downloaded_prefix_through_timeout(hold_log, monkeypatch):
    from src.server.services import transcript_files as files, transcript_output as output

    body = _jsonl({"type": "user", "text": "ready"})
    first, slow = [
        ListedFile("t1", "t1", f"turn-{i:04}.jsonl", str(i) * 64, len(body), "u1")
        for i in (1, 2)
    ]

    async def download(session, file):
        hold_log.append((file.path,))
        if file == first:
            return body
        try:
            await asyncio.Future()
        finally:
            hold_log.append(("closed",))

    monkeypatch.setattr(files.stored_db, "load_transcript_contents", AsyncMock(return_value={}))
    monkeypatch.setattr(files, "_download", download)
    monkeypatch.setattr(output, "_READ_SECONDS", 0.2)
    monkeypatch.setattr(output, "_MAX_TEXT", len("Turn 1\nuser: ready") + 8)
    assert await output._read_prefix(1, [first, slow]) == ["Turn 1\nuser: ready"]
    assert hold_log == [("hold", 2 * len(body)), (first.path,), (slow.path,), ("closed",), ("release",)]


@pytest.mark.asyncio
async def test_numbered_reads_leave_room_for_a_drive_save(monkeypatch):
    from src.server.services import transcript_output as output
    from src.server.services.drive import content_bytes

    file = ListedFile("t1", "t1", "turn-0001.jsonl", "a" * 64, 1, "u1")
    release, full = asyncio.Event(), asyncio.Event()
    admitted = 0

    async def blocked(*args, **kwargs):
        nonlocal admitted
        admitted += 1
        if admitted == 4:
            full.set()
        await release.wait()
        return [b""]

    monkeypatch.setattr(output, "read_turn_files", blocked)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        for _ in range(9):
            tasks.create_task(output._read_prefix(1, [file]))
        await full.wait()
        async with content_bytes.holding(1):
            assert admitted == 4
        release.set()
    assert admitted == 9


@pytest.mark.asyncio
async def test_drive_timeout_starts_when_each_download_begins(monkeypatch):
    from src.server.services import transcript_files as files

    picked = [
        ListedFile("t1", "t1", f"turn-{i:04}.jsonl", str(i) * 64, 1, "u1")
        for i in range(5)
    ]

    async def download(session, file):
        await asyncio.sleep(0.07)
        return b"x"

    monkeypatch.setattr(files.stored_db, "load_transcript_contents", AsyncMock(return_value={}))
    monkeypatch.setattr(files, "_download", download)
    monkeypatch.setattr(files, "_BLOB_FETCHES", 1)
    monkeypatch.setattr(files, "_DOWNLOAD_SECONDS", 0.3)
    assert await files.read_turn_files(picked) == [b"x"] * len(picked)


@pytest.mark.asyncio
@pytest.mark.parametrize("abort", [False, True])
async def test_the_hold_outlasts_running_downloads(thread_reads, hold_log, monkeypatch, abort):
    from src.server.database import thread_transcripts as stored_db
    from src.server.database import workspace_file_blobs
    from src.server.services import transcript_files

    if abort:
        monkeypatch.setattr(transcript_files, "_BLOB_FETCHES", 1)

    started, release = asyncio.Event(), asyncio.Event()
    failed, cleaning = asyncio.Event(), asyncio.Event()

    async def download(session, file):
        if started.is_set():
            failed.set()
            raise workspace_file_blobs.BlobFetchError("gone")
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleaning.set()
            await release.wait()
            hold_log.append(("sibling ended",))

    monkeypatch.setattr(stored_db, "load_transcript_contents", AsyncMock(return_value={}))
    monkeypatch.setattr(transcript_files, "_download", download)
    task = asyncio.create_task(thread_page.thread_markdown("t1", "u1", max_bytes=CAP))
    try:
        await asyncio.wait_for(started.wait(), 2)
        if abort:
            task.cancel()
        else:
            await asyncio.wait_for(failed.wait(), 2)
        await asyncio.wait_for(cleaning.wait(), 2)
        assert ("release",) not in hold_log
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError if abort else DriveError) as refused:
        await task
    if not abort:
        assert refused.value.code == "unavailable"
    assert hold_log.index(("sibling ended",)) < hold_log.index(("release",))


@pytest.mark.asyncio
async def test_the_hold_outlasts_a_render_whose_caller_is_cancelled(
    thread_reads, hold_log, monkeypatch
):
    started, go = threading.Event(), threading.Event()
    render = thread_page.page.render_thread

    def rendering(*args):
        started.set()
        go.wait(5)
        hold_log.append(("render ended",))
        return render(*args)

    monkeypatch.setattr(thread_page.page, "render_thread", rendering)
    task = asyncio.ensure_future(thread_page.thread_markdown("t1", "u1", max_bytes=CAP))
    try:
        for _ in range(200):
            if started.is_set():
                break
            await asyncio.sleep(0.01)
        assert started.is_set()
        task.cancel()
        await asyncio.sleep(0.05)
        assert ("release",) not in hold_log
        go.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        go.set()
    assert hold_log.index(("render ended",)) < hold_log.index(("release",))
