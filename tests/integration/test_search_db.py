"""What the palette's search finds, in what order and for whom, against real
PostgreSQL.

Maya has a workspace of her own, and reaches the Semis desk, a shared one,
with Lee. The rows are written straight to the tables; what fills the search
index from a turn or a task is covered where it is a query of its own.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio

from src.server.database.artifacts import ClaimedComment
from src.server.database.search import index, read, tasks, vocabulary
from src.server.database.search.scope import Scope
from src.server.services.artifacts import comments
from src.server.services.search import query
from tests.integration.thread_fixtures import app_rows

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

MAYA, LEE, HOLDER = "se-maya", "se-lee", "shared-00000000-0000-4000-8000-0000000000fe"
DAY = datetime(2026, 12, 1, 12, tzinfo=UTC)


class World:
    """Rows as their writers leave them, each call one more."""

    def __init__(self, conn) -> None:
        self.conn = conn
        self.count = 0

    async def run(self, sql: str, *params):
        await self.conn.execute(sql, params)

    async def workspace(self, owner: str, name: str) -> str:
        ws = str(uuid.uuid4())
        await self.run(
            "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
            " VALUES (%s, %s, %s, %s, 'running')", ws, owner, name, name,
        )
        return ws

    async def thread(self, ws: str, title: str, *, at=DAY, archived=False, by=MAYA,
                     shared=False, chat=False, fork=None) -> str:
        thread = str(uuid.uuid4())
        self.count += 1
        await self.run(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
            " current_status, thread_index, title, created_by, updated_at, archived_at,"
            " workspace_shared_at, group_chat, metadata)"
            " VALUES (%s, %s, 'completed', %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
            thread, ws, self.count, title, by, at, at if archived else None,
            at if shared or chat else None, chat, fork or "{}",
        )
        return thread

    async def turn(self, thread: str, index: int, user: str, answer: str = "", *, at=DAY,
                   status="completed", indexed=True) -> str:
        run = str(uuid.uuid4())
        await self.run(
            "INSERT INTO conversation_responses (conversation_response_id,"
            " conversation_thread_id, turn_index, status, created_at)"
            " VALUES (%s, %s, %s, 'in_progress', %s)", run, thread, index, at,
        )
        if status != "in_progress":
            await self.run(
                "UPDATE conversation_responses SET status = %s"
                " WHERE conversation_response_id = %s", status, run,
            )
        if indexed:
            await self.run(
                "INSERT INTO thread_search_turns (conversation_thread_id, turn_index,"
                " conversation_response_id, attempt_no, user_text, answer_text, turn_at, read_at)"
                " VALUES (%s, %s, %s, 1, %s, %s, %s, %s)",
                thread, index, run, user, answer, at, at,
            )
        return run

    async def task(self, thread: str, task_id: str, name: str = "Look it up") -> None:
        await self.run(
            "INSERT INTO subagent_tasks (thread_id, task_id, description) VALUES (%s, %s, %s)",
            thread, task_id, name,
        )

    async def task_run(self, thread: str, task_id: str, parent: str | None, *, at=DAY,
                       status="completed") -> str:
        run = str(uuid.uuid4())
        await self.run(
            "INSERT INTO subagent_runs (task_run_id, thread_id, task_id, parent_run_id,"
            " started_at) VALUES (%s, %s, %s, %s, %s)", run, thread, task_id, parent, at,
        )
        if status != "in_progress":
            await self.run(
                "UPDATE subagent_runs SET status = %s, finalized_at = %s WHERE task_run_id = %s",
                status, at + timedelta(minutes=1), run,
            )
        return run

    async def post(self, thread: str, user: str, text: str, *, at=DAY, parent=None,
                   bot: str | None = None) -> str:
        post = str(uuid.uuid4())
        self.count += 1
        await self.run(
            "INSERT INTO thread_posts (post_id, thread_id, author_kind, user_id, bot_name,"
            " bot_handle, number, text, created_at, parent_post_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            post, thread, "bot" if bot else "member", user, bot, bot and bot.lower(),
            self.count, text, at, parent,
        )
        return post


@pytest.fixture
def posts_on(monkeypatch):
    """The deployment has group chats on."""
    from src.server.services.bots import seats

    monkeypatch.setattr(seats, "is_feature_enabled_system", lambda _feature: True)


@pytest_asyncio.fixture
async def world(patched_get_db_connection, cleanup_tables, monkeypatch, posts_on):
    app_rows(monkeypatch)
    async with patched_get_db_connection() as conn:
        w = World(conn)
        for user in (MAYA, LEE):
            await w.run(
                "INSERT INTO users (user_id, name) VALUES (%s, %s)", user, user[3:].title()
            )
        await w.run(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", HOLDER
        )
        w.own = await w.workspace(MAYA, "Own")
        w.desk = await w.workspace(HOLDER, "Semis desk")
        await w.run(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by)"
            " VALUES (%s, %s, 'org', %s)", w.desk, HOLDER, MAYA,
        )
        yield w


async def _turns(q: str, user: str = MAYA, **given):
    return (await query.search(user, q, kinds=["turns"], limit=50, **given)).turns


async def _paged(q: str, kind: str, limit: int, **given) -> list:
    hits, cursor = [], None
    while True:
        page = await query.search(MAYA, q, kinds=[kind], limit=limit, cursor=cursor, **given)
        for hit in getattr(page, kind):
            assert hit not in hits, "a page gave a row the ones before it had"
            hits.append(hit)
        if (cursor := getattr(page.next_cursor, kind)) is None:
            return hits


async def test_one_order_over_every_source(world):
    """Live before archived, the words as typed before the words apart, then
    the newest, whatever they were found in; and a page a row at a time
    finds what one page does."""
    w = world
    live, old = await w.thread(w.own, "live"), await w.thread(w.own, "old", archived=True)
    chat = await w.thread(w.desk, "Chip desk", chat=True)
    await w.turn(live, 0, "margin, and gross", at=DAY + timedelta(days=9))
    parent = await w.turn(live, 1, "", "nothing here", at=DAY)
    await w.turn(old, 0, "gross margin", at=DAY + timedelta(days=8))
    await w.task(live, "tsk001", "Read the filings")
    run = await w.task_run(live, "tsk001", parent, at=DAY + timedelta(days=2))
    now = (await tasks.tasks_to_index(live))[1]
    await tasks.write_tasks(live, [tasks.IndexedTask(run, "the gross margin fell")], read_at=now)
    await w.post(chat, LEE, "Gross margin is thin.", at=DAY + timedelta(days=1))
    await w.post(chat, MAYA, "gross, then margin", at=DAY + timedelta(days=3))

    hits = await _turns("gross margin", shared=[w.desk])
    assert [(h.source, h.side, h.archived) for h in hits] == [
        ("task", "agent", False),
        ("post", "agent", False),
        ("turn", "user", False),
        ("post", "user", False),
        ("turn", "user", True),
    ]
    assert (hits[0].task_id, hits[0].task_name, hits[0].turn_index) == ("tsk001", "Read the filings", 1)
    assert await _paged("gross margin", "turns", 1, shared=[w.desk]) == hits

    # Inside the thread, its tasks with its turns; inside the chat, its posts.
    assert [h.source for h in await _turns("gross margin", thread_id=live)] == ["task", "turn"]
    assert len(await _turns("gross margin", thread_id=chat, shared=[w.desk])) == 2


async def test_a_side_holding_the_words_as_typed_is_the_one_shown(world):
    thread = await world.thread(world.own, "t")
    await world.turn(thread, 0, "margin that is gross", "The gross margin fell.")
    [hit] = await _turns("gross margin")
    assert (hit.side, hit.snippet) == ("agent", "The gross margin fell.")


async def test_the_cap_is_a_threads_over_every_source(world):
    w = world
    thread = await w.thread(w.own, "t")
    for i in range(4):
        run = await w.turn(thread, i, "margin", at=DAY + timedelta(days=i))
        await w.task(thread, f"tsk00{i}")
        task_run = await w.task_run(thread, f"tsk00{i}", run, at=DAY + timedelta(days=i))
        now = (await tasks.tasks_to_index(thread))[1]
        await tasks.write_tasks(thread, [tasks.IndexedTask(task_run, "margin")], read_at=now)
    assert len(await _turns("margin")) == query.TURNS_PER_THREAD
    assert len(await _turns("margin", thread_id=thread)) == 8


async def test_dates_hold_across_pages(world):
    w = world
    for i in range(6):
        at = DAY + timedelta(days=i)
        thread = await w.thread(w.own, f"margin {i}", at=at, archived=i == 3)
        await w.turn(thread, 0, f"margin {i}", at=at)
        await w.run(
            "INSERT INTO workspace_files (workspace_id, file_path, file_name, file_size,"
            " content_hash, kind, sandbox_modified_at) VALUES (%s, %s, %s, 1, 'h', 'file', %s)",
            w.own, f"margin{i}.md", f"margin{i}.md", at,
        )
    # From the first of them, up to and not including the last.
    window = {"since": DAY + timedelta(days=1), "until": DAY + timedelta(days=5)}
    turns = await _paged("margin", "turns", 1, **window)
    assert [(h.snippet, h.archived) for h in turns] == [
        ("margin 4", False), ("margin 2", False), ("margin 1", False), ("margin 3", True),
    ]
    threads = await _paged("margin", "threads", 1, **window)
    assert [h.title for h in threads] == ["margin 4", "margin 2", "margin 1", "margin 3"]
    files = await _paged("margin", "files", 1, **window)
    assert [h.name for h in files] == [f"margin{i}.md" for i in (4, 3, 2, 1)]


async def test_each_source_is_dated_by_its_own_time(world):
    """A report by when its run ended, a post by when it was sent."""
    w = world
    chat = await w.thread(w.desk, "Chip desk", chat=True)
    thread = await w.thread(w.own, "t")
    run = await w.turn(thread, 0, "go")
    reports = []
    for i in range(3):
        at = DAY + timedelta(days=i)
        await w.task(thread, f"tsk00{i}")
        reports.append(await w.task_run(thread, f"tsk00{i}", run, at=at))
        await w.post(chat, LEE, "margin", at=at)
    now = (await tasks.tasks_to_index(thread))[1]
    await tasks.write_tasks(thread, [tasks.IndexedTask(r, "margin") for r in reports], read_at=now)

    # The run ended a minute after it started, which is where the day opens.
    window = {"since": DAY + timedelta(days=1), "until": DAY + timedelta(days=2)}
    hits = await _turns("margin", shared=[w.desk], **window)
    assert [(h.source, h.turn_at) for h in hits] == [
        ("task", DAY + timedelta(days=1, minutes=1)), ("post", DAY + timedelta(days=1)),
    ]


async def test_posts_are_for_who_reaches_the_chat_now(world, monkeypatch):
    w = world
    chat = await w.thread(w.desk, "Chip desk", chat=True)
    message = await w.post(chat, LEE, "wafer supply")
    mine = await w.post(chat, MAYA, "which wafer?", parent=message, at=DAY + timedelta(hours=1))
    await w.post(chat, LEE, "wafer, says the bot", bot="Ada", at=DAY + timedelta(hours=2))

    bot, comment, post = await _turns("wafer", shared=[w.desk])
    assert (bot.author.name, bot.side) == ("Ada", "agent")
    assert (comment.post_id, comment.comment_id, comment.author) == (message, mine, None)
    assert (post.post_id, post.author.name, post.thread_title) == (message, "Lee", "Chip desk")

    async def preview(shared):
        return await query.preview(MAYA, chat, post_id=mine, q="wafer", shared=shared)

    shown = await preview([w.desk])
    assert (shown.user_text, shown.answer_text, shown.comment_id) == ("which wafer?", "", mine)

    # Reach is read at the search: lost, the posts go; so with the feature off.
    assert await _turns("wafer") == [] and await preview([]) is None
    from src.server.services.bots import seats

    monkeypatch.setattr(seats, "is_feature_enabled_system", lambda _feature: False)
    assert await _turns("wafer", shared=[w.desk]) == [] and await preview([w.desk]) is None


async def test_a_side_chat_is_its_authors_while_its_parent_is_there(world):
    w = world

    def fork(parent: str, **also) -> str:
        return json.dumps({"fork": {
            "kind": "side_chat", "thread_id": parent, "by": MAYA,
            "borrow": {"turn_base": 0}, **also,
        }})

    parent = await w.thread(w.desk, "The parent", shared=True, by=LEE)
    side = await w.thread(w.desk, "Side chat", fork=fork(parent))
    await w.turn(side, 0, "an aside on wafers")
    closed = await w.thread(w.desk, "Side chat", fork=fork(parent, closed=True))
    await w.turn(closed, 0, "an aside on wafers")
    orphan = await w.thread(w.desk, "Side chat", fork=fork(str(uuid.uuid4())))
    await w.turn(orphan, 0, "an aside on wafers")

    [hit] = await _turns("aside", shared=[w.desk])
    # Named by the thread it opens in, having only "Side chat" of its own.
    assert (hit.thread_id, hit.side_chat_of, hit.thread_title) == (side, parent, "The parent")
    assert (await query.preview(MAYA, side, shared=[w.desk])).user_text == "an aside on wafers"
    assert await _turns("aside", LEE, shared=[w.desk]) == []
    assert (await query.search(MAYA, "side chat", kinds=["threads"], limit=9, shared=[w.desk])).threads == []

    await w.run("UPDATE conversation_threads SET archived_at = now() WHERE conversation_thread_id = %s", parent)
    assert [h.archived for h in await _turns("aside", shared=[w.desk])] == [True]


async def test_a_copied_forks_turns_are_found_once(world):
    """Forks made before they borrowed hold their source's turns as rows of
    their own."""
    w = world
    source = await w.thread(w.own, "source")
    await w.turn(source, 0, "wafer supply", "It is tight.")
    copy = await w.thread(
        w.own, "copy", fork=json.dumps({"fork": {"kind": "durable", "thread_id": source}})
    )
    await w.turn(copy, 0, "wafer supply", "It is tight.")
    await w.turn(copy, 1, "wafer price", at=DAY + timedelta(days=1))

    assert [(h.thread_id, h.turn_index) for h in await _turns("wafer")] == [(copy, 1), (source, 0)]
    # Alone in its own thread, or with its source gone, it is the one to find.
    assert len(await _turns("wafer", thread_id=copy)) == 2
    await w.run("DELETE FROM conversation_threads WHERE conversation_thread_id = %s", source)
    assert [h.turn_index for h in await _turns("wafer")] == [1, 0]


async def test_a_fork_is_searched_as_it_shows(world):
    """Inside a fork, the turns it shows from its source are its own; outside,
    the source's rows are the ones found."""
    w = world
    source = await w.thread(w.own, "source", archived=True)
    kept = await w.turn(source, 0, "wafer supply", "It is tight.")
    # The last turn the fork took, and one the source went on to.
    last = await w.turn(source, 1, "wafer price", at=DAY + timedelta(days=1))
    await w.turn(source, 2, "wafer demand", at=DAY + timedelta(days=2))
    await w.task(source, "tsk001")
    run = await w.task_run(source, "tsk001", kept)
    now = (await tasks.tasks_to_index(source))[1]
    await tasks.write_tasks(source, [tasks.IndexedTask(run, "wafer report")], read_at=now)
    for turn, text in enumerate(("wafer supply", "wafer price")):
        await w.run(
            "INSERT INTO conversation_queries (conversation_query_id, conversation_thread_id,"
            " turn_index, content, type, created_at) VALUES (%s, %s, %s, %s, 'initial', %s)",
            str(uuid.uuid4()), source, turn, text, DAY,
        )
    seq = await (await w.conn.execute(
        "SELECT max(run_seq) AS last FROM conversation_responses WHERE conversation_thread_id = %s", (source,)
    )).fetchone()
    fork = await w.thread(w.own, "fork", fork=json.dumps({"fork": {
        "kind": "durable", "cut": "through_turn", "thread_id": source, "turn_index": 1, "by": MAYA,
        "checkpoint_id": None, "copy_scratchpad": False, "tasks": 0, "title": None,
        "at": DAY.isoformat(),
        "borrow": {"turn_base": 2, "checkpoint_id": None, "ancestors": [{
            "thread_id": source, "first_turn": 0, "through_turn": 1, "response_id": last,
            "run_horizon": seq["last"], "runs_through": 2,
        }]},
    }}))
    await w.turn(fork, 2, "wafer yield", at=DAY + timedelta(days=3))

    inside = await _paged("wafer", "turns", 1, thread_id=fork)
    assert [(h.thread_id, h.turn_index, h.snippet, h.thread_title, h.archived) for h in inside] == [
        (fork, 2, "wafer yield", "fork", False),
        (fork, 1, "wafer price", "fork", False),
        (fork, 0, "wafer supply", "fork", False),
    ]
    shown = await query.preview(MAYA, fork, 0)
    assert (shown.thread_id, shown.title, shown.user_text) == (fork, "fork", "wafer supply")
    assert await query.preview(MAYA, fork, 3) is None and await query.preview(LEE, fork, 0) is None
    assert (await query.search(MAYA, "suply", kinds=["turns"], limit=9, thread_id=fork)).corrected == "supply"
    assert [h.thread_id for h in await _turns("wafer")].count(fork) == 1

    # Edited in the source, the fork no longer shows it.
    await w.run("DELETE FROM conversation_responses WHERE conversation_response_id = %s", last)
    assert [h.turn_index for h in await _turns("wafer", thread_id=fork)] == [2, 0]


async def test_a_borrowed_turn_answered_again_mid_search_is_left_out(world, monkeypatch):
    """What the fork shows is read before the search: a turn its source ran
    again between the two is not the one the fork saw."""
    w = world
    source = await w.thread(w.own, "source")
    seen = await w.turn(source, 0, "wafer supply")
    seq = await (await w.conn.execute(
        "SELECT run_seq FROM conversation_responses WHERE conversation_response_id = %s", (seen,)
    )).fetchone()
    fork = await w.thread(w.own, "fork", fork=json.dumps({"fork": {"kind": "durable", "thread_id": source, "borrow": {"turn_base": 1}}}))

    async def borrowed(*_):
        return ((source, 0, seq["run_seq"]),)

    monkeypatch.setattr(query, "_borrowed", borrowed)
    assert [h.snippet for h in await _turns("wafer", thread_id=fork)] == ["wafer supply"]
    await w.run("DELETE FROM conversation_responses WHERE conversation_response_id = %s", seen)
    await w.turn(source, 0, "wafer secrets")
    assert await _turns("wafer", thread_id=fork) == []
    assert await query.preview(MAYA, fork, 0) is None
    assert (await query.search(MAYA, "secrts", kinds=["turns"], limit=9, thread_id=fork)).corrected is None


async def test_a_colleagues_question_names_them(world):
    w = world
    thread = await w.thread(w.desk, "Shared", shared=True, by=LEE)
    for turn, sender in enumerate((LEE, MAYA, "se-gone", None)):
        run = await w.turn(thread, turn, "wafer question", "It is tight.", at=DAY + timedelta(hours=turn))
        await w.run("UPDATE conversation_responses SET user_id = %s WHERE conversation_response_id = %s", sender, run)

    hits = await _turns("question", shared=[w.desk], thread_id=thread)
    names = {h.turn_index: h.author and (h.author.name,) for h in hits}
    # Someone whose account has no name is still someone else.
    assert names == {0: ("Lee",), 1: None, 2: (None,), 3: None}
    assert (await query.preview(MAYA, thread, 0, shared=[w.desk])).author.name == "Lee"
    assert (await query.preview(LEE, thread, 0, shared=[w.desk])).author is None


async def test_a_message_sent_while_a_turn_ran_is_found_as_its_own(world):
    w = world
    thread = await w.thread(w.desk, "Margins", by=MAYA, shared=True)
    run = await w.turn(thread, 0, "compare gross margin", "margins compared")
    await w.run("UPDATE conversation_responses SET user_id = %s WHERE conversation_response_id = %s", MAYA, run)
    _, read_at = await index.turns_to_index(thread)
    later = DAY + timedelta(days=1)
    sent = [
        index.SentMessage("key-lee", "leave out the foundries", LEE, later),
        index.SentMessage("2", "and add a chart of gross margin", MAYA, None),
    ]
    row = index.IndexedTurn(run, "compare gross margin", "margins compared", True, DAY, sent)
    assert await index.write_turns(thread, [row], read_at=read_at) == 1
    assert await index.write_turns(thread, [row], read_at=read_at) == 0, "nothing changed"

    mine = {"shared": [w.desk]}
    [hit] = await _turns("foundries", **mine)
    assert (hit.turn_index, hit.side, hit.source, hit.message_id) == (0, "user", "turn", "key-lee")
    assert hit.author.name == "Lee" and hit.turn_at == later
    # Each is matched alone, and one that names no time takes the turn's.
    assert not await _turns("foundries chart", **mine)
    hits = await _turns("gross margin", **mine)
    assert {h.message_id for h in hits} == {None, "2"} and all(h.author is None for h in hits)
    assert not await _turns("foundries", until=later, **mine)

    shown = await query.preview(MAYA, thread, 0, message_id="key-lee", q="foundries", **mine)
    assert shown.user_text == "leave out the foundries" and shown.answer_text == "margins compared"
    assert shown.author.name == "Lee" and shown.message_id == "key-lee"
    assert (await query.preview(MAYA, thread, 0, **mine)).message_id is None
    assert await query.preview(MAYA, thread, 0, message_id="gone", **mine) is None
    answer = await query.search(MAYA, "foundreis", kinds=["turns"], limit=9, **mine)
    assert answer.corrected == "foundries"


async def test_a_page_of_hits_goes_on_through_a_turns_messages(world):
    w = world
    thread = await w.thread(w.own, "t")
    run = await w.turn(thread, 0, "margin")
    sent = [index.SentMessage(f"k{n}", f"margin {n}", MAYA, DAY) for n in range(4)]
    row = index.IndexedTurn(run, "margin", "", True, DAY, sent)
    _, read_at = await index.turns_to_index(thread)
    await index.write_turns(thread, [row], read_at=read_at)
    hits = await _paged("margin", "turns", 2, thread_id=thread)
    assert sorted(h.message_id or "" for h in hits) == ["", "k0", "k1", "k2", "k3"]


async def test_a_turn_indexed_before_its_messages_were_read_is_read_again_once(world):
    w = world
    thread = await w.thread(w.own, "t")
    await w.turn(thread, 0, "nothing was sent during this one")
    run = await w.turn(thread, 1, "go")
    await w.run(
        "UPDATE conversation_responses SET metadata = %s::jsonb WHERE conversation_response_id = %s",
        json.dumps({"steering_inputs": ["wait"]}), run,
    )

    async def stale() -> list[int]:
        return next(t.turns for t in await index.walk_threads(limit=50) if t.thread_id == thread)

    assert await stale() == [1]
    _, read_at = await index.turns_to_index(thread)
    unread = index.IndexedTurn(run, "go", "", False, DAY)
    await index.write_turns(thread, [unread], read_at=read_at)
    assert await stale() == [], "an unread answer has retries of its own"
    # Read, it held nothing a person sent, which is known from then on.
    await index.write_turns(thread, [index.IndexedTurn(run, "go", "", True, DAY)], read_at=read_at)
    assert await stale() == []


def _send(note: str, words: list[str]) -> tuple[str, dict]:
    """A send of file comments as its writer stores it: the block written for
    the agent, and beside it what a reader is shown."""
    claimed = [
        ClaimedComment(
            comment_id=str(n), artifact_id="a1", workspace_id="w1", kind="file",
            path="reports/q3.html", place="reports/q3.html", title="Q3", number=n,
            anchor={"kind": "element", "path": "#margin", "quote": "41%"}, delivered=[text],
        )
        for n, text in enumerate(words, 1)
    ]
    shown = comments.shown_send(note, claimed, reading="chat", parts=[])
    return comments.render_message(note, claimed).text, shown.model_dump(mode="json")


async def _comment_send(w, thread: str, index_: int, note: str, words: list[str]) -> str:
    """One stored as a turn's message."""
    content, shown = _send(note, words)
    await w.run(
        "INSERT INTO conversation_queries (conversation_query_id, conversation_thread_id,"
        " turn_index, content, type, metadata, created_at)"
        " VALUES (%s, %s, %s, %s, 'initial', %s::jsonb, %s)",
        str(uuid.uuid4()), thread, index_, content, json.dumps({"artifact_comments": shown}), DAY,
    )
    return content


async def _sent_to(w, thread: str, body: str) -> None:
    """A comment a send carried to ``thread``, as the send leaves it."""
    link, comment = str(uuid.uuid4()), str(uuid.uuid4())
    await w.run(
        "INSERT INTO share_links (code, workspace_id, kind, path, artifact_id)"
        " VALUES (%s, %s, 'file', 'reports/q3.html', %s)", link[:12], w.own, link,
    )
    await w.run(
        "INSERT INTO artifact_comments (comment_id, artifact_id, user_id, number, path, anchor,"
        " delivery, sent_from, thread_id)"
        " VALUES (%s, %s, %s, 1, 'reports/q3.html', '{}', 'sent', 'note', %s)", comment, link, MAYA, thread,
    )
    await w.run(
        "INSERT INTO artifact_comment_messages (comment_id, seq, author, body, sent_at, request_key, thread_id)"
        " VALUES (%s, 1, 'user', %s, NOW(), %s, %s)", comment, body, str(uuid.uuid4()), thread,
    )


async def test_a_send_of_comments_is_found_by_its_words_alone_and_read_again_once(world, monkeypatch):
    from src.server.services.history import committed
    from src.server.services.search.index import clean_text, index_turns

    w = world
    thread = await w.thread(w.own, "Memo")
    long = "Say why the margin moved. " * 30 + "Cite the footnote."
    quoted = '<quote source="chat">' + "cost " * 6_500 + "</quote> Compare these"
    for n, (note, words) in enumerate([
        ("Tighten the section", [long, "Check the filing"]),
        ("", ["Round this to one decimal"]),
        # The words themselves hold the tag, or lost some of a quote: neither
        # says whether the row was read as words.
        ("", ["Why does <file-comments> show here?"]),
        (quoted, ["Shorten the caption"]),
        # Cut inside the block's own tag.
        ("x" * 31_988, ["Too far to reach"]),
    ]):
        # Indexed before the words were read: the row holds the block.
        await w.turn(thread, n, clean_text(await _comment_send(w, thread, n, note, words)))
    # Sent while a turn ran, where only the note was kept: here there was none.
    during, other = await w.thread(w.own, "Chart"), await w.thread(w.own, "Notes")
    ran = await w.turn(during, 0, "go")
    block, shown = _send("", ["Label the axis"])
    await _sent_to(w, during, "Label the axis")
    await w.run("UPDATE thread_search_turns SET sent_during = '[]'::jsonb")
    await w.turn(other, 0, "Why does <file-comments> show here?")

    async def committed_texts(*_args, **_kwargs):
        sent = committed.SentDuring("k-1", comments.sent_words(block), MAYA, DAY)
        return committed.CommittedTexts({}, frozenset(), sent={ran: [sent]})

    monkeypatch.setattr(committed, "read_committed_texts", committed_texts)

    async def stale() -> dict[str, list[int]]:
        return {t.thread_id: t.turns for t in await index.walk_threads(limit=50) if t.turns}

    assert await stale() == {thread: [0, 1, 2, 3, 4], during: [0]}
    assert await _turns("anchor", thread_id=thread), "the tags are found while the rows are stale"

    for each, turns in (await stale()).items():
        await index_turns(each, turn_indexes=turns)

    assert await stale() == {}
    for tag in ("anchor", "41%", "reports"):
        assert await _turns(tag, thread_id=thread) == []
    # A long comment is found past where its chip is clipped.
    for word, turn in (("tighten", 0), ("footnote", 0), ("filing", 0), ("caption", 3)):
        assert [h.turn_index for h in await _turns(word, thread_id=thread)] == [turn], word
    [alone] = await _turns("decimal", thread_id=thread)
    assert (alone.turn_index, alone.snippet) == (1, "Round this to one decimal")
    assert [h.thread_id for h in await _turns("axis")] == [during]

    # A previous build still running writes the block back, and moves only the
    # time it knows of.
    await w.run(
        "UPDATE thread_search_turns SET user_text = %s, read_at = read_at + interval '1 second'"
        " WHERE conversation_thread_id = %s AND turn_index = 1", block, thread,
    )
    assert await stale() == {thread: [1]}


async def test_a_turn_is_read_once_for_its_words_and_what_was_sent_during_it(world, monkeypatch):
    """Read on their own, the messages sent during turns have no index, and a
    search by a user with enough threads scanned every user's turns for them."""
    statements = []

    async def capture(_row, sql, params, **_kwargs):
        statements.append((sql, params))
        return []

    monkeypatch.setattr(read, "fetch", capture)
    await read.search_turns(Scope(MAYA), ["margin"], limit=5, per_thread=3)
    [(sql, params)] = statements
    rows = await (await world.conn.execute(f"EXPLAIN (COSTS OFF) {sql}", params)).fetchall()

    # Once to match, and once for the texts of the page's rows.
    assert str(rows).count("on thread_search_turns s") == 2


async def test_a_search_is_never_compiled_nor_changes_the_session_it_borrows(world, monkeypatch):
    """Compiling the statement took longer than running it. The session goes
    back to the pool, so what the read sets must end with it."""
    settings = (
        "SELECT pg_backend_pid() AS pid, current_setting('jit') AS jit,"
        " current_setting('statement_timeout') AS after"
    )

    @dataclass
    class Settings:
        pid: int
        jit: str
        after: str

    conn = world.conn

    @asynccontextmanager
    async def this_session():
        yield conn

    monkeypatch.setattr(read.pool, "get_db_connection", this_session)
    await conn.execute("SET jit = on")
    try:
        before = await (await conn.execute(settings)).fetchone()
        [during] = await read.fetch(Settings, settings, {}, timeout="4s")
        assert during == Settings(before["pid"], "off", "4s")
        assert await (await conn.execute(settings)).fetchone() == before
    finally:
        await conn.execute("RESET jit")


async def test_a_walk_a_previous_build_saved_starts_over(world):
    fresh = index.Walk(None, 0.0, False)
    await world.run("UPDATE thread_search_walk SET words_slice_at = NULL")
    assert await index.read_walk() == fresh, "one from before the words were read"

    at = (DAY, str(uuid.uuid4()))
    await index.save_walk(at, rest_s=60, finished=False)
    assert (await index.read_walk()).after == at
    await index.save_walk(None, rest_s=3600, finished=True)
    walk = await index.read_walk()
    assert walk.finished and walk.wait_s > 3000

    # A previous build ends its own walk, and moves only the time it knows of.
    await world.run(
        "UPDATE thread_search_walk SET next_slice_at = now() + interval '1 day', finished_at = now()"
    )
    assert await index.read_walk() == fresh


async def test_an_untitled_thread_is_named_by_the_words_sent_with_its_comments(world):
    from src.server.database.conversation.threads_read import get_threads_for_user

    w = world
    noted, bare = await w.thread(w.own, ""), await w.thread(w.own, "")
    await _comment_send(w, noted, 0, "Tighten this", ["Say why"])
    await _comment_send(w, bare, 0, "", ["Say why", "Cite it"])
    listed, _ = await get_threads_for_user(MAYA)
    named = {str(t["conversation_thread_id"]): t["first_query_content"] for t in listed}
    assert named == {noted: "Tighten this\n\nSay why", bare: "Say why\n\nCite it"}
    found = (await query.search(MAYA, "cite", kinds=["threads"], limit=5)).threads
    assert [(t.thread_id, t.title) for t in found] == [(bare, "Say why\n\nCite it")]


async def test_without_tasks_a_report_neither_answers_nor_corrects(world):
    w = world
    thread = await w.thread(w.own, "t")
    turn = await w.turn(thread, 0, "how did earnings do")
    await w.task(thread, "tsk001")
    run = await w.task_run(thread, "tsk001", turn)
    now = (await tasks.tasks_to_index(thread))[1]
    await tasks.write_tasks(thread, [tasks.IndexedTask(run, "earnigns up")], read_at=now)

    asked = {"kinds": ["turns"], "limit": 9, "thread_id": thread}
    assert [h.source for h in (await query.search(MAYA, "earnigns", **asked)).turns] == ["task"]
    answer = await query.search(MAYA, "earnigns", tasks=False, **asked)
    assert answer.corrected == "earnings" and [h.source for h in answer.turns] == ["turn"]


async def test_which_run_a_tasks_report_is_read_from(world):
    w = world
    thread = await w.thread(w.own, "t")
    first = await w.turn(thread, 0, "go")
    for task_id in ("resumed", "stopped", "drawn", "nested"):
        await w.task(thread, task_id)
    await w.task_run(thread, "resumed", first)
    second = await w.turn(thread, 1, "again")
    again = await w.task_run(thread, "resumed", second, at=DAY + timedelta(hours=1))
    # A run that was stopped reported nothing, so the one before it stands.
    kept = await w.task_run(thread, "stopped", first)
    await w.task_run(thread, "stopped", second, at=DAY + timedelta(hours=1), status="cancelled")
    # A turn still running, and a workflow's own step, which no turn launched.
    live = await w.turn(thread, 2, "", status="in_progress", indexed=False)
    await w.task_run(thread, "drawn", live)
    await w.task_run(thread, "nested", None)

    found, read_at = await tasks.tasks_to_index(thread)
    assert {t.task_id: t.task_run_id for t in found} == {"resumed": again, "stopped": kept}
    assert await index.stale_tasks_since(DAY, limit=9) == [index.StaleThread(thread, [])]
    # The walk flags the thread the tasks are of, and no other.
    other = await w.thread(w.own, "no tasks")
    assert {t.thread_id: t.stale_tasks for t in await index.walk_threads(limit=9)} == {
        thread: True, other: False,
    }

    rows = [tasks.IndexedTask(again, "newer"), tasks.IndexedTask(kept, "kept")]
    assert await tasks.write_tasks(thread, rows, read_at=read_at) == 2
    assert (await tasks.tasks_to_index(thread))[0] == []
    assert await index.stale_tasks_since(DAY, limit=9) == []

    # The turn that resumed it is edited away: its report goes with it, and
    # the one before is due again.
    await w.run("DELETE FROM conversation_responses WHERE conversation_response_id = %s", second)
    [due], read_at = await tasks.tasks_to_index(thread)
    assert due.task_id == "resumed" and due.task_run_id != again


async def test_an_older_report_never_lands_on_a_newer(world):
    w = world
    thread = await w.thread(w.own, "t")
    turn = await w.turn(thread, 0, "go")
    await w.task(thread, "tsk001")
    old = await w.task_run(thread, "tsk001", turn)
    [_], early = await tasks.tasks_to_index(thread)
    new = await w.task_run(thread, "tsk001", turn, at=DAY + timedelta(hours=1))
    _, late = await tasks.tasks_to_index(thread)

    assert await tasks.write_tasks(thread, [tasks.IndexedTask(new, "newer")], read_at=late) == 1
    assert await tasks.write_tasks(thread, [tasks.IndexedTask(old, "older")], read_at=early) == 0
    [hit] = await _turns("newer")
    assert hit.source == "task"


async def test_a_writer_that_never_saw_the_newer_run_does_not_replace_its_report(world):
    """The race itself: the older report's write starts before the newer run's
    commits, so only the row it then waits for can tell it."""
    w = world
    thread = await w.thread(w.own, "t")
    turn = await w.turn(thread, 0, "go")
    await w.task(thread, "tsk001")
    old = await w.task_run(thread, "tsk001", turn)
    _, read_at = await tasks.tasks_to_index(thread)
    async with w.conn.transaction():
        new = await w.task_run(thread, "tsk001", turn, at=DAY + timedelta(hours=1))
        await w.run(
            "INSERT INTO thread_search_tasks (conversation_thread_id, task_id, task_run_id,"
            " turn_index, report, reported_at, run_started_at, read_at)"
            " VALUES (%s, 'tsk001', %s, 0, 'newer', %s, %s, %s)",
            thread, new, DAY + timedelta(hours=1), DAY + timedelta(hours=1), read_at,
        )
        late = asyncio.create_task(
            tasks.write_tasks(thread, [tasks.IndexedTask(old, "older")], read_at=read_at)
        )
        done, _ = await asyncio.wait({late}, timeout=1)
        assert not done, "the older write did not wait for the newer's row"
    assert await late == 0
    assert [h.source for h in await _turns("newer")] == ["task"] and not await _turns("older")


async def test_a_correction_uses_only_words_the_reader_could_find(world):
    w = world
    thread = await w.thread(w.own, "Quarterly earnings")
    await w.turn(thread, 0, "how did they do")
    theirs = await w.thread(w.desk, "Private", by=LEE)
    await w.turn(theirs, 0, "zirconium supply")
    chat = await w.thread(w.desk, "Chip desk", chat=True)
    await w.post(chat, LEE, "the interposer is the limit")

    answer = await query.search(MAYA, "earnigns", kinds=["threads", "turns"], limit=9)
    assert answer.corrected == "earnings" and answer.threads[0].thread_id == thread
    # Lee keeps the thread private: neither found nor told of.
    mine = {"kinds": ["turns"], "limit": 9, "shared": [w.desk]}
    assert (await query.search(MAYA, "zirconum", **mine)).corrected is None
    assert (await query.search(LEE, "zirconum", **mine)).corrected == "zirconium"
    # A group chat's words, while its workspace is reached.
    assert (await query.search(MAYA, "interposr", **mine)).corrected == "interposer"
    assert (await query.search(MAYA, "interposr", **{**mine, "shared": []})).corrected is None

    scope = Scope(MAYA, thread_id=thread)
    assert await vocabulary.absent(scope, ["they", "earnings"]) == ["earnings"]


async def test_an_index_row_reads_back_as_its_key():
    """A cursor's key is what the row carries, whatever its source."""
    row = read.TurnMatch(
        thread_id=str(uuid.uuid4()), thread_title="", workspace_id="", workspace_name="",
        turn_index=0, turn_at=DAY, in_user=True, text="", is_pinned=False, has_title=True,
        source="post", item=str(uuid.uuid4()),
    )
    params: dict = {}
    key = query.decode_cursor(query.encode_cursor(query.Cursor("turns", row.key))).key
    read._TURN_PAGE.after(key, params)
    assert tuple(params.values()) == row.key
