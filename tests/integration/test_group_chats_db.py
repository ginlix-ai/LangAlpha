"""Group chats as their own kind of thread, against real PostgreSQL.

The desk and its people are ``test_bot_seats_posts_db``'s: two group chats
(``shared``, ``other``), a regular thread shared with the desk (``open``)
and one Maya keeps private. A group chat is made shared and holds no bot
(the row's own check), takes plain posts from every member and bot calls
from those with bots, is unread by its posts alone, is left out of every
other list, is never cleaned up as unused, and never starts a run.

A post may be a comment under a top-level message, one level deep, and may
quote a post of its own place; the chat's page leaves comments out and
sums them up on their message, and names those by others not yet seen.
"""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock

import psycopg
import pytest

from src.server.contracts.group_chat import GroupBot
from tests.integration import test_bot_seats_posts_db as desk
from tests.integration.test_bot_seats_posts_db import (
    HOLDER,
    LEE,
    MAYA,
    RAY,
    TEO,
    _post,
    _refusal,
    _seed,
    _set,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

# The desk's fixtures, its autouse tuple rows included.
_tuple_rows, accounts, feed = desk._tuple_rows, desk.accounts, desk.feed


async def _maya_own(conn) -> str:
    ws = uuid.uuid4()
    await _set(
        conn,
        "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
        " VALUES (%s, %s, 'Maya own', 'own', 'running')",
        ws, MAYA,
    )
    return str(ws)


async def _mira_conversation(conn, s) -> None:
    """Mira's own conversation, which a call to her lands a job on."""
    own = await _maya_own(conn)
    await _set(
        conn,
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
        " current_status, thread_index, bot_id, bot_role)"
        " VALUES (%s, %s, 'completed', 0, %s, 'conversation')",
        uuid.uuid4(), own, s.mira,
    )


async def _mentions(conn) -> int:
    cur = await conn.execute(
        "SELECT count(*) AS n FROM hook_outbox WHERE hook_type = 'bot_mention'"
    )
    return (await cur.fetchone())["n"]


async def _chat_rows(user: str, s, **kw):
    from src.server.database.conversation.viewer_threads import group_chats_for_member

    return await group_chats_for_member(s.ws, user, **kw)


async def _unseen(user: str, s, chat: str) -> bool:
    from src.server.app.threads.items import thread_list_item

    rows, _ = await _chat_rows(user, s)
    (row,) = [r for r in rows if str(r["conversation_thread_id"]) == chat]
    return thread_list_item(row).unseen


async def test_the_row_holds_a_group_chat_shared_and_botless(
    patched_get_db_connection, cleanup_tables
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

        indexes = iter(range(10, 20))

        def insert(shared_at: str, bot: str | None, chat: bool = True):
            return conn.execute(
                "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
                " current_status, thread_index, group_chat, workspace_shared_at, bot_id,"
                f" bot_role) VALUES (%s, %s, 'completed', %s, %s, {shared_at}, %s,"
                " CASE WHEN %s::uuid IS NOT NULL THEN 'work' END)",
                (uuid.uuid4(), s.ws, next(indexes), chat, bot, bot),
            )

        for shared_at, bot in (("NULL", None), ("now()", s.mira)):
            with pytest.raises(psycopg.errors.CheckViolation) as e:
                await insert(shared_at, bot)
            assert e.value.diag.constraint_name == "ck_threads_group_chat"
        # A regular thread, private or a bot's work, is no concern of it.
        await insert("NULL", None, chat=False)
        await insert("NULL", s.mira, chat=False)
        with pytest.raises(psycopg.errors.CheckViolation):
            await _set(
                conn,
                "UPDATE conversation_threads SET workspace_shared_at = NULL"
                " WHERE conversation_thread_id = %s",
                s.shared,
            )


async def test_a_member_with_bots_makes_one_in_a_shared_workspace(
    patched_get_db_connection, cleanup_tables, accounts, monkeypatch
):
    from src.server.services.bots import seats
    from src.server.services.thread_posts import group_chats

    published = AsyncMock()
    monkeypatch.setattr(group_chats, "publish_user_event", published)
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        own = await _maya_own(conn)

    made = await group_chats.create_group_chat(LEE, s.ws, "  TSMC   capex ")
    assert made.group_chat is True and made.title == "TSMC capex"
    assert made.workspace_id == s.ws
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT group_chat, workspace_shared_at IS NOT NULL AS shared, created_by, title,"
            " bot_id FROM conversation_threads WHERE conversation_thread_id = %s",
            (made.thread_id,),
        )
        assert dict(await cur.fetchone()) == {
            "group_chat": True, "shared": True, "created_by": LEE, "title": "TSMC capex",
            "bot_id": None,
        }
    (event,) = published.await_args_list
    assert event.args[1]["group_chat"] is True and event.args[1]["shared"] is True
    assert event.args[1]["thread_id"] == made.thread_id

    assert await _refusal(group_chats.create_group_chat(MAYA, own, "Mine")) == (
        400, "not_in_shared_workspace",
    )
    assert await _refusal(group_chats.create_group_chat(RAY, s.ws, "Out")) == (
        404, "Workspace not found",
    )
    monkeypatch.setattr(seats, "user_feature_enabled", AsyncMock(return_value=False))
    assert await _refusal(group_chats.create_group_chat(LEE, s.ws, "Off")) == (403, "bots_off")
    monkeypatch.setattr(seats, "user_feature_enabled", AsyncMock(return_value=True))
    async with patched_get_db_connection() as conn:
        await _set(
            conn, "UPDATE shared_workspaces SET member_bots = false WHERE workspace_id = %s", s.ws
        )
    assert await _refusal(group_chats.create_group_chat(LEE, s.ws, "Off")) == (
        403, "member_bots_off",
    )
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM conversation_threads WHERE group_chat"
        )
        assert (await cur.fetchone())["n"] == 3


async def test_a_plain_post_needs_only_the_chat(
    patched_get_db_connection, cleanup_tables, accounts, feed, monkeypatch
):
    """A member whose bots are off still writes; the post calls no bot and
    hands nothing to one, and a retry returns it. Calling a bot needs the
    caller's bots, its seat and the desk's switch."""
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    monkeypatch.setattr(
        seats, "user_feature_enabled", AsyncMock(side_effect=lambda uid, _f: uid != LEE)
    )
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await _mira_conversation(conn, s)

    first = await service.post_as_member(LEE, s.shared, _post("Morning all", key="k"))
    again = await service.post_as_member(LEE, s.shared, _post("Morning all", key="k"))
    assert first.created and not again.created
    assert again.post.post_id == first.post.post_id
    assert first.post.to_bots == [] and first.post.author.kind == "member"
    assert await _refusal(service.post_as_member(LEE, s.shared, _post("x", s.lex))) == (
        404, "Not Found",
    )
    assert await _refusal(service.post_as_member(LEE, s.open, _post("x"))) == (
        409, "not_a_group_chat",
    )
    async with patched_get_db_connection() as conn:
        assert await _mentions(conn) == 0

    # Maya's call is handed to Mira's conversation, once.
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    async with patched_get_db_connection() as conn:
        assert await _mentions(conn) == 1
        await _set(
            conn, "UPDATE shared_workspaces SET member_bots = false WHERE workspace_id = %s", s.ws
        )
    # The switch off: plain posts land, a call does not.
    assert (await service.post_as_member(MAYA, s.shared, _post("Still here"))).created
    assert await _refusal(service.post_as_member(MAYA, s.shared, _post("x", s.mira))) == (
        403, "member_bots_off",
    )
    async with patched_get_db_connection() as conn:
        assert await _mentions(conn) == 1
        cur = await conn.execute(
            "SELECT count(*) AS n FROM thread_posts WHERE thread_id = %s", (s.shared,)
        )
        assert (await cur.fetchone())["n"] == 3


async def test_a_post_is_unread_to_everyone_but_its_writer(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    """A member's own post moves their cursor past it; reading moves the
    reader's; a bot's post moves nobody's, its owner's included."""
    from src.server.database.conversation.shared_thread_reads import stamp_member_post_seen
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    # Nothing written yet: nothing unread.
    assert not await _unseen(MAYA, s, s.shared)
    lee = (await service.post_as_member(LEE, s.shared, _post("TSMC guided up"))).post
    rows, _ = await _chat_rows(LEE, s)
    (row,) = [r for r in rows if str(r["conversation_thread_id"]) == s.shared]
    assert row["latest_post_seq"] == lee.seq <= row["last_seen_run_seq"]
    assert not await _unseen(LEE, s, s.shared)
    assert await _unseen(MAYA, s, s.shared) and await _unseen(TEO, s, s.shared)
    # The other chat stays read.
    assert not await _unseen(MAYA, s, s.other)

    # A post of another chat reads nothing here.
    other = (await service.post_as_member(LEE, s.other, _post("Elsewhere"))).post
    assert await stamp_member_post_seen(s.shared, MAYA, other.post_id) is None
    assert await stamp_member_post_seen(s.shared, MAYA, lee.post_id) == {
        "last_seen_run_seq": lee.seq, "latest_run_seq": lee.seq,
    }
    assert not await _unseen(MAYA, s, s.shared)
    assert await _unseen(TEO, s, s.shared)

    await seats.seat_bot(MAYA, s.mira, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    assert not await _unseen(MAYA, s, s.shared)
    await service.write_bot_post(GroupBot(s.mira, MAYA), s.shared, "Margins held.")
    assert await _unseen(MAYA, s, s.shared) and await _unseen(LEE, s, s.shared)


async def test_every_other_list_leaves_group_chats_out(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database.conversation.threads_read import (
        get_recent_threads_for_user,
        get_threads_for_user,
        get_workspace_threads,
        list_computer_threads,
    )
    from src.server.database.conversation.viewer_threads import (
        threads_with_shared,
        workspace_threads_for_member,
    )
    from src.server.database.search.read import search_threads
    from src.server.database.search.scope import Scope

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        computer = uuid.uuid4()
        await _set(
            conn,
            "INSERT INTO computers (computer_id, user_id, status, provider_ref)"
            " VALUES (%s, %s, 'running', 'sb-1')",
            computer, HOLDER,
        )
        await _set(
            conn, "UPDATE workspaces SET computer_id = %s WHERE workspace_id = %s", computer, s.ws
        )
    # A post moves a chat to the top of its own list, never into another.
    from src.server.services.thread_posts import service

    await service.post_as_member(LEE, s.other, _post("Capex up"))

    def ids(rows, key="conversation_thread_id"):
        return {str(r[key]) for r in rows}

    rows, total = await workspace_threads_for_member(s.ws, LEE)
    assert ids(rows) == {s.open} and total == 1
    rows, total = await workspace_threads_for_member(s.ws, MAYA)
    assert ids(rows) == {s.open, s.private} and total == 2
    rows, total = await threads_with_shared(LEE, [s.ws])
    assert ids(rows) == {s.open} and total == 1
    # The holder's own reads, which its workspace's lists go through.
    rows, total = await get_workspace_threads(s.ws)
    assert ids(rows) == {s.open, s.private} and total == 2
    rows, total = await get_threads_for_user(HOLDER)
    assert ids(rows) == {s.open, s.private} and total == 2
    assert ids(await get_recent_threads_for_user(HOLDER, limit=10)) == {s.open, s.private}
    _, rows = await list_computer_threads(str(computer))
    assert ids(rows) == {s.open}
    found = await search_threads(Scope(LEE, shared=[s.ws]), ["orchid"], limit=10)
    assert {m.thread_id for m in found} == {s.open}
    found = await search_threads(Scope(HOLDER), ["orchid"], limit=10)
    assert {m.thread_id for m in found} == {s.open, s.private}


async def test_the_group_chat_list_is_newest_activity_first(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    def ids(rows):
        return [str(r["conversation_thread_id"]) for r in rows]

    await service.post_as_member(LEE, s.shared, _post("First"))
    rows, total = await _chat_rows(TEO, s)
    assert ids(rows) == [s.shared, s.other] and total == 2
    await service.post_as_member(LEE, s.other, _post("Then this"))
    rows, _ = await _chat_rows(TEO, s)
    assert ids(rows) == [s.other, s.shared]
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira margins?", s.mira))
    answer = (await service.write_bot_post(GroupBot(s.mira, MAYA), s.shared, "x" * 300)).post

    rows, total = await _chat_rows(MAYA, s, limit=1)
    assert ids(rows) == [s.shared] and total == 2
    (row,) = rows
    assert row["latest_post_id"] == answer.post_id and row["latest_post_seq"] == answer.seq
    assert row["last_post_author_kind"] == "bot" and row["last_post_author_name"] == "Mira"
    assert row["last_post_mine"] is False and row["last_post_text"] == "x" * 300
    assert row["last_post_created_at"] == answer.created_at
    rows, _ = await _chat_rows(LEE, s, offset=1)
    (row,) = rows
    assert row["last_post_author_kind"] == "member" and row["last_post_author_name"] == "St-Lee"
    assert row["last_post_mine"] is True and row["last_post_text"] == "Then this"

    async with patched_get_db_connection() as conn:
        await _set(
            conn,
            "UPDATE conversation_threads SET archived_at = now() WHERE conversation_thread_id = %s",
            s.shared,
        )
    rows, total = await _chat_rows(TEO, s)
    assert ids(rows) == [s.other] and total == 1
    rows, total = await _chat_rows(TEO, s, archived=True)
    assert ids(rows) == [s.shared] and total == 1


async def test_a_group_chat_is_never_deleted_as_unused(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database.conversation.threads_write import delete_unused_thread
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await service.post_as_member(LEE, s.other, _post("Kept"))

    for chat in (s.shared, s.other):
        assert await delete_unused_thread(chat, request_key=str(uuid.uuid4())) is False
    # A regular thread no turn started in goes.
    assert await delete_unused_thread(s.private, request_key=str(uuid.uuid4())) is True
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT conversation_thread_id::text AS id FROM conversation_threads"
            " WHERE conversation_thread_id IN (%s, %s, %s)",
            (s.shared, s.other, s.private),
        )
        assert {r["id"] for r in await cur.fetchall()} == {s.shared, s.other}


async def test_start_refuses_a_run_in_a_group_chat(patched_get_db_connection, cleanup_tables):
    from src.server.contracts.refusals import Refusal
    from src.server.database.runs.lifecycle import QuerySpec, start_run

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    def start(thread: str):
        return start_run(
            run_id=str(uuid.uuid4()),
            thread_id=thread,
            request_key=str(uuid.uuid4()),
            query=QuerySpec(query_id=str(uuid.uuid4()), content="hi", query_type="initial"),
            metadata={"msg_type": "agent", "user_id": MAYA},
            user_id=MAYA,
        )

    with pytest.raises(Refusal) as e:
        await start(s.shared)
    assert e.value.status_code == 409
    assert e.value.detail["code"] == e.value.detail["type"] == "group_chat"
    await start(s.open)
    async with patched_get_db_connection() as conn:
        for table in ("conversation_responses", "conversation_queries"):
            cur = await conn.execute(
                f"SELECT conversation_thread_id::text AS id FROM {table}"
            )
            assert [r["id"] for r in await cur.fetchall()] == [s.open]


async def test_posts_page_back_from_the_newest(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    written = [
        (await service.post_as_member(LEE, s.shared, _post(f"post {n}"))).post for n in range(5)
    ]
    elsewhere = (await service.post_as_member(LEE, s.other, _post("elsewhere"))).post
    assert [p.seq for p in written] == sorted({p.seq for p in written})

    pages, before, more = [], None, True
    while more:
        read = await service.read_posts(TEO, s.shared, before=before, limit=2)
        page, more = read.posts, read.has_more
        pages.append([p.text for p in page])
        before = page[0].post_id
    assert pages == [["post 3", "post 4"], ["post 1", "post 2"], ["post 0"]]
    read = await service.read_posts(TEO, s.shared, before=written[2].post_id, limit=2)
    assert [p.post_id for p in read.posts] == [w.post_id for w in written[:2]]
    assert read.has_more is False
    assert await _refusal(
        service.read_posts(TEO, s.shared, before=elsewhere.post_id, limit=2)
    ) == (404, "post_not_found")


# ---------------------------------------------------------------------------
# Quote and comment
# ---------------------------------------------------------------------------


def _say(
    text: str,
    parent: str | None = None,
    quote: str | None = None,
    words: str | None = None,
    key: str | None = None,
):
    from src.server.models.thread_post import ThreadPostIn, ThreadPostQuoteIn

    return ThreadPostIn(
        text=text,
        parent_id=parent,
        quote=ThreadPostQuoteIn(post_id=quote, text=words) if quote else None,
        request_key=key,
    )


async def _write(s, user: str, text: str, chat: str | None = None, **kw) -> dict:
    """A post written straight through the rows, failing on a refusal."""
    from tests.integration.test_group_chat_files_db import _write as write

    written = await write(s, user, text, [], chat, **kw)
    assert not isinstance(written, str), written
    return written.row


async def _refused(s, user: str, **kw) -> str:
    from tests.integration.test_group_chat_files_db import _write as write

    return await write(s, user, "x", [], **kw)


async def _write_as_mira(s, text: str, **kw) -> dict:
    return await _write(s, MAYA, text, bot=s.mira, **kw)


#: The next number of the chat named by the statement's next parameter, as
#: ``write_post`` gives it.
_NEXT = "(SELECT COALESCE(max(number), 0) + 1 FROM thread_posts WHERE thread_id = %s)"


async def _call_mira_unseen(conn, s) -> None:
    """A call to Mira in the chat, which she must have to post there, as a
    top-level row nobody reads as a comment and no cursor moves for."""
    await _set(
        conn,
        "WITH p AS (INSERT INTO thread_posts (thread_id, number, author_kind, user_id, text,"
        " to_bot_id)"
        f" VALUES (%s, {_NEXT}, 'member', %s, '@mira', %s) RETURNING post_id, thread_id)"
        " INSERT INTO thread_post_calls (post_id, bot_id, thread_id, ordinal)"
        " SELECT post_id, %s, thread_id, 0 FROM p ON CONFLICT DO NOTHING",
        s.shared, s.shared, MAYA, s.mira, s.mira,
    )


class _Explained:
    """A connection whose statements are explained instead of run, so a
    read's own SQL shows its plan."""

    def __init__(self, conn) -> None:
        self._conn = conn

    def cursor(self, **kw):
        return _ExplainCursor(self._conn.cursor(**kw))


class _ExplainCursor:
    def __init__(self, cur) -> None:
        self._cur = cur

    async def __aenter__(self):
        await self._cur.__aenter__()
        return self

    async def __aexit__(self, *exc):
        return await self._cur.__aexit__(*exc)

    async def execute(self, sql, params=None):
        await self._cur.execute("EXPLAIN " + sql, params)

    async def fetchall(self):
        return await self._cur.fetchall()


async def test_migration_179_holds_comments_and_quotes(
    patched_get_db_connection, cleanup_tables
):
    """The columns, the two self references with their delete rules, the
    quote's length check, the number's checks and the indexes, as the
    deployed schema has them."""
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        cur = await conn.execute(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns"
            " WHERE table_name = 'thread_posts'"
            " AND column_name IN ('parent_post_id', 'quote_post_id', 'quote_text', 'number')"
        )
        assert {(r["column_name"], r["data_type"], r["is_nullable"]) for r in await cur.fetchall()} == {
            ("number", "integer", "NO"),
            ("parent_post_id", "uuid", "YES"),
            ("quote_post_id", "uuid", "YES"),
            ("quote_text", "text", "YES"),
        }
        cur = await conn.execute(
            """
            SELECT a.attname AS col, c.confdeltype AS on_delete, c.confrelid::regclass::text AS ref
              FROM pg_constraint c
              JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
             WHERE c.conrelid = 'thread_posts'::regclass AND c.contype = 'f'
               AND a.attname IN ('parent_post_id', 'quote_post_id')
            """
        )
        assert {(r["col"], r["on_delete"], r["ref"]) for r in await cur.fetchall()} == {
            ("parent_post_id", "c", "thread_posts"),
            ("quote_post_id", "n", "thread_posts"),
        }
        cur = await conn.execute(
            "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'thread_posts'"
        )
        indexes = {r["indexname"]: r["indexdef"] for r in await cur.fetchall()}
        assert "(thread_id, created_at, post_id) WHERE (parent_post_id IS NULL)" in (
            indexes["idx_thread_posts_top"]
        )
        assert "(parent_post_id, created_at, post_id) WHERE (parent_post_id IS NOT NULL)" in (
            indexes["idx_thread_posts_comments"]
        )
        assert "(thread_id, post_seq)" in indexes["idx_thread_posts_seq"]
        assert "WHERE" not in indexes["idx_thread_posts_seq"]
        assert "(quote_post_id) WHERE (quote_post_id IS NOT NULL)" in (
            indexes["idx_thread_posts_quote"]
        )

        async def insert(number: int | None = None, **cols) -> str:
            cur = await conn.execute(
                "INSERT INTO thread_posts (thread_id, number, author_kind, user_id, text,"
                " parent_post_id, quote_post_id, quote_text)"
                f" VALUES (%s, COALESCE(%s, {_NEXT}), 'member', %s, 'x', %s, %s, %s)"
                " RETURNING post_id::text AS id",
                (s.shared, number, s.shared, LEE, cols.get("parent"), cols.get("quote"),
                 cols.get("words")),
            )
            return (await cur.fetchone())["id"]

        top = await insert()
        # One number per post of a chat, from 1; another chat counts its own.
        with pytest.raises(psycopg.errors.UniqueViolation) as e:
            await insert(1)
        assert e.value.diag.constraint_name == "uq_thread_posts_number"
        with pytest.raises(psycopg.errors.CheckViolation):
            await insert(0)
        await _set(
            conn,
            "INSERT INTO thread_posts (thread_id, number, author_kind, user_id, text)"
            " VALUES (%s, 1, 'member', %s, 'there')",
            s.other, LEE,
        )
        for words in ("", "w" * 4001):
            with pytest.raises(psycopg.errors.CheckViolation):
                await insert(quote=top, words=words)
        await insert(parent=top)
        quoting = await insert(quote=top, words="w" * 4000)
        # The original's delete takes its comments and leaves a quote its words.
        await _set(conn, "DELETE FROM thread_posts WHERE post_id = %s", top)
        cur = await conn.execute(
            "SELECT post_id::text AS id, quote_post_id, quote_text FROM thread_posts"
            " WHERE thread_id = %s",
            (s.shared,),
        )
        assert [(r["id"], r["quote_post_id"], r["quote_text"]) for r in await cur.fetchall()] == [
            (quoting, None, "w" * 4000),
        ]


async def test_a_post_points_only_at_its_own_place(
    patched_get_db_connection, cleanup_tables, accounts
):
    """A comment goes under a top-level message of the chat; a quote names
    a post of the new post's place; words not in the original quote it
    whole; a retry returns the first post whatever it names this time."""

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    top = await _write(s, LEE, "TSMC guided **capex** up to $40bn, see [the call](https://x.test/a)")
    second = await _write(s, LEE, "Margins next")
    elsewhere = await _write(s, LEE, "Capex chat", chat=s.other)
    comment = await _write(s, MAYA, "Up from $32bn", parent_id=top["post_id"])
    assert (comment["parent_id"], comment["parent_number"]) == (top["post_id"], top["number"])
    # Comments take the chat's next number, as messages do.
    assert [p["number"] for p in (top, second, elsewhere, comment)] == [1, 2, 1, 3]
    sibling = await _write(s, TEO, "Agreed", parent_id=top["post_id"])

    async def write(**kw):
        return await _refused(s, MAYA, **kw)

    assert await write(parent_id=comment["post_id"]) == "comment_on_comment"
    assert await write(parent_id=elsewhere["post_id"]) == "parent_not_found"
    assert await write(parent_id=str(uuid.uuid4())) == "parent_not_found"
    assert await write(quote_post_id=elsewhere["post_id"]) == "quote_not_found"
    assert await write(quote_post_id=str(uuid.uuid4())) == "quote_not_found"
    # In the chat: a top-level message, never a comment.
    assert await write(quote_post_id=comment["post_id"]) == "quote_elsewhere"
    quoted = await _write(
        s, MAYA, "Big", quote_post_id=top["post_id"], quote_text=" guided CAPEX up to $40 "
    )
    assert quoted["parent_id"] is None and quoted["quote_post_id"] == top["post_id"]
    assert (quoted["quote_number"], quoted["parent_number"]) == (top["number"], None)
    assert quoted["quote_text"] == "guided CAPEX up to $40"
    assert quoted["quote_author_kind"] == "member" and quoted["quote_user_name"] == "St-Lee"
    # In comments: the message or one of its comments, never another place.
    on_parent = await _write(
        s, TEO, "Yes", parent_id=top["post_id"], quote_post_id=top["post_id"],
        quote_text="the call",
    )
    assert on_parent["quote_text"] == "the call"
    on_sibling = await _write(
        s, LEE, "Same", parent_id=top["post_id"], quote_post_id=sibling["post_id"]
    )
    assert on_sibling["quote_post_id"] == sibling["post_id"] and on_sibling["quote_text"] is None
    assert await write(parent_id=top["post_id"], quote_post_id=second["post_id"]) == (
        "quote_elsewhere"
    )
    under_second = await _write(s, LEE, "Margins?", parent_id=second["post_id"])
    assert await write(parent_id=top["post_id"], quote_post_id=under_second["post_id"]) == (
        "quote_elsewhere"
    )
    # Forged words, a link's target, or more than a quote keeps: the whole post.
    long_top = await _write(s, LEE, "a" * 5000)
    for target, words in (
        (top, "guided capex down"),
        (top, "x.test"),
        (long_top, "a" * 4001),
        (top, "  "),
    ):
        forged = await _write(s, MAYA, "Hm", quote_post_id=target["post_id"], quote_text=words)
        assert forged["quote_post_id"] == target["post_id"] and forged["quote_text"] is None

    first = await _write(s, TEO, "Once", parent_id=top["post_id"], request_key="k1")
    from tests.integration.test_group_chat_files_db import _write as write_raw

    for parent in (second["post_id"], str(uuid.uuid4()), None):
        again = await write_raw(s, TEO, "Twice", [], parent_id=parent, request_key="k1")
        assert again.created is False
        assert again.row["post_id"] == first["post_id"]
        assert again.row["parent_id"] == top["post_id"] and again.row["text"] == "Once"


async def test_the_main_list_leaves_comments_out_and_sums_them_up(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bot_seats as seats_db
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats_db.place_bot(s.mira, MAYA, s.ws)
    tops = [await _write(s, LEE, f"top {n}") for n in range(3)]
    first = tops[0]["post_id"]
    comments = [
        # Maya's call lets Mira comment.
        await _write(s, MAYA, "c0", parent_id=first, calls=s.mira),
        await _write(s, LEE, "c1", parent_id=first),
        await _write(s, MAYA, "c2", parent_id=first),
        await _write_as_mira(s, "c3", parent_id=first),
        await _write(s, TEO, "c4", parent_id=first),
    ]
    lone = await _write(s, LEE, "on top 1", parent_id=tops[1]["post_id"])

    rows, more = await posts_db.page(s.shared, limit=50)
    assert [r["post_id"] for r in rows] == [t["post_id"] for t in tops] and more is False
    pages, before, more = [], None, True
    while more:
        rows, more = await posts_db.page(s.shared, before_post=before, limit=2, parent=first)
        pages.append([r["text"] for r in rows])
        before = rows[0]["post_id"]
    assert pages == [["c3", "c4"], ["c1", "c2"], ["c0"]]
    rows, _ = await posts_db.page(s.shared, limit=10, parent=first)
    assert [r["text"] for r in rows] == ["c0", "c1", "c2", "c3", "c4"]
    # Before a message, and leaving one out.
    rows, more = await posts_db.page(
        s.shared, limit=10, before_post=tops[2]["post_id"], leave_out=tops[0]["post_id"]
    )
    assert [r["post_id"] for r in rows] == [tops[1]["post_id"]] and more is False

    # One call for the whole page: a message with no comments is left out.
    summaries = await posts_db.comment_summaries([t["post_id"] for t in tops])
    assert set(summaries) == {first, tops[1]["post_id"]}
    one = summaries[first]
    last = comments[-1]
    assert (one["count"], one["last_post_id"], one["last_seq"], one["last_at"]) == (
        5, last["post_id"], last["post_seq"], last["created_at"],
    )
    # Distinct writers, most recent first: Mira apart from Maya, Lee past three.
    assert [(p["author_kind"], p["user_id"], p["bot_name"]) for p in one["people"]] == [
        ("member", TEO, None), ("bot", MAYA, "Mira"), ("member", MAYA, None),
    ]
    assert one["people"][1]["bot_id"] == s.mira and one["people"][1]["user_name"] == "St-Maya"
    two = summaries[tops[1]["post_id"]]
    assert (two["count"], two["last_post_id"]) == (1, lone["post_id"])
    assert [p["user_name"] for p in two["people"]] == ["St-Lee"]
    assert await posts_db.comment_summaries([]) == {}
    assert await posts_db.comment_summaries(["not-a-uuid"]) == {}


async def test_unseen_comments_are_others_past_the_readers_cursor(
    patched_get_db_connection, cleanup_tables, accounts, monkeypatch, test_db_uri
):
    from src.server.database import bot_seats as seats_db
    from src.server.database import pool
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats_db.place_bot(s.mira, MAYA, s.ws)
    t1 = (await _write(s, LEE, "t1"))["post_id"]
    t2 = (await _write(s, LEE, "t2"))["post_id"]
    c1 = await _write(s, LEE, "c1", parent_id=t2)
    async with patched_get_db_connection() as conn:
        await _call_mira_unseen(conn, s)
    c2 = await _write_as_mira(s, "c2", parent_id=t1)
    c3 = await _write(s, LEE, "c3", parent_id=t1)
    c4 = await _write(s, TEO, "c4", parent_id=t2)
    await _write(s, LEE, "elsewhere", chat=s.other)

    async def unseen(user: str, **kw):
        return [
            (u["post_id"], u["count"], u["first_seq"])
            for u in await posts_db.unseen_comments(s.shared, user, **kw)
        ]

    async def cursor(user: str, seq: int) -> None:
        async with patched_get_db_connection() as conn:
            await _set(
                conn,
                "INSERT INTO shared_thread_reads (conversation_thread_id, user_id,"
                " last_seen_run_seq) VALUES (%s, %s, %s)"
                " ON CONFLICT (conversation_thread_id, user_id)"
                " DO UPDATE SET last_seen_run_seq = EXCLUDED.last_seen_run_seq",
                s.shared, user, seq,
            )

    # Maya has no read row: everything counts, her own bot's comment too.
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM shared_thread_reads WHERE user_id = %s", (MAYA,)
        )
        assert (await cur.fetchone())["n"] == 0
    assert await unseen(MAYA) == [(t2, 2, c1["post_seq"]), (t1, 2, c2["post_seq"])]
    assert await unseen(MAYA, limit=1) == [(t2, 2, c1["post_seq"])]
    await cursor(MAYA, c2["post_seq"])
    assert await unseen(MAYA) == [(t1, 1, c3["post_seq"]), (t2, 1, c4["post_seq"])]
    # Her own comment moves her cursor past it; set back, it still never counts.
    c5 = await _write(s, MAYA, "c5", parent_id=t1)
    assert await unseen(MAYA) == []
    await cursor(MAYA, c2["post_seq"])
    assert await unseen(MAYA) == [(t1, 1, c3["post_seq"]), (t2, 1, c4["post_seq"])]
    # Teo's own comment moved his cursor: only Maya's after it is new to him.
    assert await unseen(TEO) == [(t1, 1, c5["post_seq"])]

    async with patched_get_db_connection() as conn:
        await conn.execute("ANALYZE thread_posts")
    explain = await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True)
    try:
        await explain.execute("SET enable_seqscan = off")

        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def explained(conn=None):
            yield _Explained(explain)

        monkeypatch.setattr(pool, "get_db_connection", explained)
        plan = "\n".join(r["QUERY PLAN"] for r in await posts_db.unseen_comments(s.shared, TEO))
    finally:
        await explain.close()
    assert "idx_thread_posts_seq" in plan, plan


async def test_the_chats_last_post_is_its_newest_comment_too(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.app.threads.items import thread_list_item

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    top = await _write(s, LEE, "TSMC guided up")
    comment = await _write(s, TEO, "By how much?", parent_id=top["post_id"])

    def row_of(rows):
        (row,) = [r for r in rows if str(r["conversation_thread_id"]) == s.shared]
        return row

    row = row_of((await _chat_rows(MAYA, s))[0])
    assert row["latest_post_id"] == comment["post_id"]
    assert row["latest_post_seq"] == comment["post_seq"]
    assert row["last_post_comment"] is True and row["last_post_author_name"] == "St-Teo"
    item = thread_list_item(row)
    assert item.unseen and item.last_post.comment is True
    assert item.last_post.text == "By how much?"
    # A comment moves the chat up as a message does.
    await _write(s, LEE, "Elsewhere", chat=s.other)
    later = await _write(s, MAYA, "About 25%", parent_id=top["post_id"])
    rows, _ = await _chat_rows(TEO, s)
    assert str(rows[0]["conversation_thread_id"]) == s.shared
    assert rows[0]["latest_post_id"] == later["post_id"]
    # A newer message is the last post, no comment.
    message = await _write(s, LEE, "Next")
    row = row_of((await _chat_rows(MAYA, s))[0])
    assert row["latest_post_id"] == message["post_id"] and row["last_post_comment"] is False
    assert thread_list_item(row).last_post.comment is False


async def test_a_member_comments_and_quotes_through_the_service(
    patched_get_db_connection, cleanup_tables, accounts, feed, monkeypatch
):
    from src.server.services.bots import seats
    from src.server.services.thread_posts import service

    monkeypatch.setattr(service, "_nudge", lambda: None)
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    top = (await service.post_as_member(LEE, s.shared, _say("TSMC guided capex up"))).post
    elsewhere = (await service.post_as_member(LEE, s.other, _say("Capex chat"))).post

    first = await service.post_as_member(TEO, s.shared, _say("By how much?", parent=top.post_id))
    assert first.created and first.post.parent_id == top.post_id
    event = feed.await_args.args[1]
    assert event["post"]["post_id"] == first.post.post_id
    assert event["parent"]["post_id"] == top.post_id
    assert event["parent"]["comments"]["count"] == 1
    assert event["parent"]["comments"]["last_post_id"] == first.post.post_id
    second = await service.post_as_member(
        MAYA, s.shared, _say("About 25%", parent=top.post_id, quote=first.post.post_id)
    )
    event = feed.await_args.args[1]
    assert event["parent"]["comments"]["count"] == 2
    assert event["parent"]["comments"]["last_seq"] == second.post.seq
    assert [p["name"] for p in event["parent"]["comments"]["people"]] == ["St-Maya", "St-Teo"]
    assert second.post.quote.post_id == first.post.post_id and second.post.quote.whole
    assert second.post.quote.text == "By how much?"
    assert second.post.quote.author.name == "St-Teo"
    # A message carries no parent on the feed.
    quoting = await service.post_as_member(
        MAYA, s.shared, _say("Bullish", quote=top.post_id, words="guided capex")
    )
    assert "parent" not in feed.await_args.args[1]
    assert quoting.post.quote.text == "guided capex" and quoting.post.quote.whole is False
    forged = await service.post_as_member(
        MAYA, s.shared, _say("Hm", quote=top.post_id, words="guided capex down")
    )
    assert forged.post.quote.whole and forged.post.quote.text == "TSMC guided capex up"
    # A retry naming another parent returns the first and sends nothing.
    sent = feed.await_count
    once = await service.post_as_member(LEE, s.shared, _say("k", parent=top.post_id, key="k"))
    again = await service.post_as_member(LEE, s.shared, _say("k", parent=quoting.post.post_id, key="k"))
    assert not again.created and again.post.post_id == once.post.post_id
    assert again.post.parent_id == top.post_id and feed.await_count == sent + 1

    for body, refusal in (
        (_say("x", parent=first.post.post_id), (409, "comment_on_comment")),
        (_say("x", parent=elsewhere.post_id), (404, "post_not_found")),
        (_say("x", parent="not-a-uuid"), (404, "post_not_found")),
        (_say("x", quote=elsewhere.post_id), (404, "post_not_found")),
        (_say("x", quote="not-a-uuid"), (404, "post_not_found")),
        (_say("x", quote=first.post.post_id), (409, "quote_elsewhere")),
        (_say("x", parent=top.post_id, quote=quoting.post.post_id), (409, "quote_elsewhere")),
    ):
        assert await _refusal(service.post_as_member(MAYA, s.shared, body)) == refusal

    # A bot called in the chat answers under the message; never under a comment.
    await seats.seat_bot(MAYA, s.mira, s.ws)
    await service.post_as_member(MAYA, s.shared, _post("@mira how much?", s.mira))
    answer = await service.write_bot_post(
        GroupBot(s.mira, MAYA), s.shared, "About $40bn.", parent_id=top.post_id
    )
    assert answer.post.parent_id == top.post_id and answer.post.author.kind == "bot"
    event = feed.await_args.args[1]
    assert event["parent"]["comments"]["count"] == 4
    assert event["parent"]["comments"]["people"][0]["bot_name"] == "Mira"
    with pytest.raises(service.BotMayNotPost) as e:
        await service.write_bot_post(GroupBot(s.mira, MAYA), s.shared, "x", parent_id=first.post.post_id)
    assert e.value.reason == "message_not_found"


async def test_the_chats_page_names_unseen_comments_and_a_message_reads_its_own(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.services.thread_posts import service

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    tops = [
        (await service.post_as_member(LEE, s.shared, _say(f"top {n}"))).post for n in range(3)
    ]
    comments = [
        (await service.post_as_member(TEO, s.shared, _say(f"c{n}", parent=tops[0].post_id))).post
        for n in range(3)
    ]

    page = await service.read_posts(MAYA, s.shared)
    assert [p.post_id for p in page.posts] == [t.post_id for t in tops]
    assert page.posts[0].comments.count == 3
    assert page.posts[0].comments.last_post_id == comments[-1].post_id
    assert [a.name for a in page.posts[0].comments.people] == ["St-Teo"]
    assert page.posts[1].comments is None
    assert [(u.post_id, u.count, u.first_seq) for u in page.unseen_comments] == [
        (tops[0].post_id, 3, comments[0].seq),
    ]
    # Only on the newest page.
    older = await service.read_posts(MAYA, s.shared, before=tops[2].post_id)
    assert [p.post_id for p in older.posts] == [t.post_id for t in tops[:2]]
    assert older.unseen_comments == []
    # A comment is no post of the main list to page from.
    assert await _refusal(
        service.read_posts(MAYA, s.shared, before=comments[1].post_id)
    ) == (404, "post_not_found")

    post, posts, more = await service.read_comments(MAYA, s.shared, tops[0].post_id, limit=2)
    assert post.post_id == tops[0].post_id and post.comments.count == 3
    assert [p.post_id for p in posts] == [c.post_id for c in comments[1:]] and more is True
    post, posts, more = await service.read_comments(
        MAYA, s.shared, tops[0].post_id, before=comments[1].post_id
    )
    assert [p.post_id for p in posts] == [comments[0].post_id] and more is False
    assert await _refusal(
        service.read_comments(MAYA, s.shared, tops[0].post_id, before=tops[1].post_id)
    ) == (404, "post_not_found")
    post, posts, more = await service.read_comments(MAYA, s.shared, tops[1].post_id)
    assert post.comments is None and posts == [] and more is False
    for missing in (comments[0].post_id, str(uuid.uuid4()), "not-a-uuid"):
        assert await _refusal(service.read_comments(MAYA, s.shared, missing)) == (
            404, "post_not_found",
        )
    assert await _refusal(service.read_comments(RAY, s.shared, tops[0].post_id)) == (
        404, "Thread not found",
    )


# ---------------------------------------------------------------------------
# Numbers and what a bot reads
# ---------------------------------------------------------------------------


async def test_posts_written_at_once_take_every_number_once(
    patched_get_db_connection, cleanup_tables, accounts, test_db_uri
):
    """Writers on their own connections, all parked on the chat's row before
    any goes on, messages and comments alike: one count, no gap, no repeat,
    in the order they wrote."""
    import asyncio

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    top = await _write(s, LEE, "Open")
    writers = ((LEE, None), (MAYA, top["post_id"]), (TEO, None), (MAYA, top["post_id"]))
    holder = await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True)
    watcher = await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True)
    try:
        async with holder.transaction():
            await holder.execute(
                "SELECT 1 FROM conversation_threads WHERE conversation_thread_id = %s FOR UPDATE",
                (s.shared,),
            )
            writes = asyncio.gather(*(
                _write(s, user, f"w{n}", parent_id=parent)
                for n, (user, parent) in enumerate(writers)
            ))
            for _ in range(200):
                cur = await watcher.execute(
                    "SELECT count(*) FROM pg_stat_activity"
                    " WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
                if (await cur.fetchone())[0] == len(writers):
                    break
                await asyncio.sleep(0.025)
            else:
                pytest.fail("the writers never all waited on the chat")
        written = await writes
    finally:
        await holder.close()
        await watcher.close()

    assert sorted(w["number"] for w in written) == [2, 3, 4, 5]
    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT number, parent_post_id IS NOT NULL AS comment FROM thread_posts"
            " WHERE thread_id = %s ORDER BY post_seq",
            (s.shared,),
        )
        rows = await cur.fetchall()
    assert [r["number"] for r in rows] == [1, 2, 3, 4, 5]
    assert sum(r["comment"] for r in rows) == 2


async def _seven(s) -> dict[int, dict]:
    """Seven posts of the chat by number, two of them comments on #1, with a
    file on #4 and Mira's answer at #6; and #1 of the other chat."""
    from src.server.database import bot_seats as seats_db
    from tests.integration.test_group_chat_files_db import _upload
    from tests.integration.test_group_chat_files_db import _write as write

    await seats_db.place_bot(s.mira, MAYA, s.ws)
    one = await _write(s, LEE, "TSMC capex up 12%")
    rows = [
        one,
        await _write(s, MAYA, "Margins 50_50 split"),
        await _write(s, TEO, r"Saved to C:\desk\semis, a|b both", parent_id=one["post_id"]),
        (await write(s, LEE, "", [await _upload(LEE, "Orchid_Q3.pdf")])).row,
        await _write(s, MAYA, "@mira margins?", calls=s.mira),
        await _write_as_mira(s, "Margins held."),
        await _write(s, LEE, "Up 100% since", parent_id=one["post_id"]),
    ]
    await _write(s, LEE, "Capex there", chat=s.other)
    assert [r["number"] for r in rows] == list(range(1, 8))
    return {r["number"]: r for r in rows}


async def _match(s, chats=None, *, limit: int = 50, around: int = 0, **what):
    from src.server.database import thread_posts as posts_db

    rows, total, hits = await posts_db.matching(
        chats or [s.shared], posts_db.Matching(**what), limit=limit, around=around
    )
    return [r["number"] for r in rows], total, {n for _, n in hits}


@pytest.mark.parametrize(
    ("what", "numbers"),
    [
        # Any of the words, whatever the case; each taken as it is written.
        ({"words": ("CAPEX", "held")}, [1, 6]),
        ({"words": ("%",)}, [1, 7]),
        ({"words": ("_",)}, [2, 4]),
        ({"words": ("\\",)}, [3]),
        ({"words": ("a|b",)}, [3]),
        ({"words": ("q3.PDF",)}, [4]),
        ({"words": ("nowhere",)}, []),
        # A member's posts are theirs alone; their bot's are the bot's.
        ({"writer": ("member", LEE)}, [1, 4, 7]),
        ({"writer": ("member", MAYA)}, [2, 5]),
        ({"writer": ("bot", MAYA)}, []),
        ({"after": 2, "before": 5}, [3, 4]),
        ({"with_files": True}, [4]),
        ({"writer": ("member", LEE), "with_files": True}, [4]),
    ],
)
async def test_matching_reads_every_post_by_number(
    patched_get_db_connection, cleanup_tables, accounts, what, numbers
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _seven(s)
    assert await _match(s, **what) == (numbers, len(numbers), set(numbers))


async def test_matching_by_bot_time_and_place_and_what_it_reports(
    patched_get_db_connection, cleanup_tables, accounts
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    posts = await _seven(s)

    assert await _match(s, writer=("bot", s.mira)) == ([6], 1, {6})
    # From a time on, up to another not included.
    assert await _match(s, since=posts[4]["created_at"], until=posts[6]["created_at"]) == (
        [4, 5], 2, {4, 5},
    )
    # A message and its comments, and the words among them.
    assert await _match(s, under=posts[1]["post_id"]) == ([1, 3, 7], 3, {1, 3, 7})
    assert await _match(s, under=posts[1]["post_id"], words=("%",)) == ([1, 7], 2, {1, 7})
    # Those either side come along, past neither end of the chat.
    assert await _match(s, around=1, words=("\\",)) == ([2, 3, 4], 1, {3})
    assert await _match(s, around=2, words=("100",)) == ([5, 6, 7], 1, {7})
    # The newest of the matches, and how many there are in all.
    assert await _match(s, limit=3) == ([5, 6, 7], 7, {5, 6, 7})
    assert await _match(s, limit=1, around=1, words=("%",)) == ([6, 7], 2, {7})
    # By chat in the order asked, then by number.
    from src.server.database import thread_posts as posts_db

    rows, total, hits = await posts_db.matching(
        [s.other, s.shared], posts_db.Matching(words=("capex",)), limit=10
    )
    assert [(r["thread_id"], r["number"]) for r in rows] == [(s.other, 1), (s.shared, 1)]
    assert (total, hits) == (2, {(s.other, 1), (s.shared, 1)})


async def test_writers_name_everyone_who_wrote_and_a_deleted_bot_by_handle(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import bots as bots_db
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _seven(s)

    def seen(rows):
        return [(r["thread_id"], r["author_kind"], r["key"], r["user_name"]) for r in rows]

    assert seen(await posts_db.writers([s.shared])) == [
        (s.shared, "member", LEE, "St-Lee"),
        (s.shared, "bot", s.mira, "St-Maya"),
        (s.shared, "member", MAYA, "St-Maya"),
        (s.shared, "member", TEO, "St-Teo"),
    ]
    # Each chat names its own; the other chat's post is the latest.
    assert seen(await posts_db.writers([s.shared, s.other]))[:2] == [
        (s.other, "member", LEE, "St-Lee"), (s.shared, "member", LEE, "St-Lee"),
    ]
    assert await posts_db.writers([]) == []

    await bots_db.delete_bot(s.mira, MAYA)
    (bot,) = [r for r in await posts_db.writers([s.shared]) if r["author_kind"] == "bot"]
    assert (bot["key"], bot["bot_id"], bot["bot_name"]) == ("mira", None, "Mira")
    assert await _match(s, writer=("bot", "mira")) == ([6], 1, {6})


async def test_moved_on_is_anyone_but_the_bot_posting_after_the_call_in_its_place(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    posts = await _seven(s)
    call, first = posts[5], posts[1]["post_id"]

    # After #5 only Mira's own message and a comment on #1.
    assert await posts_db.moved_on(call, s.mira, None) is False
    assert await posts_db.moved_on(call, s.lex, None) is True
    assert await posts_db.moved_on(call, s.mira, first) is True
    assert await posts_db.moved_on(posts[7], s.mira, first) is False
    await _write(s, TEO, "Elsewhere", chat=s.other)
    assert await posts_db.moved_on(call, s.mira, None) is False
    await _write(s, TEO, "And?")
    assert await posts_db.moved_on(call, s.mira, None) is True


async def test_a_post_is_found_by_its_number_and_a_message_by_its_id(
    patched_get_db_connection, cleanup_tables, accounts
):
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    posts = await _seven(s)

    comment = await posts_db.numbered(s.shared, 3)
    assert (comment["post_id"], comment["parent_number"]) == (posts[3]["post_id"], 1)
    assert (await posts_db.numbered(s.other, 1))["text"] == "Capex there"
    for number in (0, -1, 8, posts_db.NUMBER_MAX + 1):
        assert await posts_db.numbered(s.shared, number) is None

    assert (await posts_db.top_post(s.shared, posts[1]["post_id"]))["number"] == 1
    for chat, post_id in (
        (s.shared, posts[3]["post_id"]),
        (s.other, posts[1]["post_id"]),
        (s.shared, str(uuid.uuid4())),
        (s.shared, "not-a-uuid"),
    ):
        assert await posts_db.top_post(chat, post_id) is None
