"""A workspace bot's conversation per group chat, against real PostgreSQL.

The desk bot lives in the Semis desk, which answers other workspaces' calls.
Cy is in the desk and in Macro, Bo in the desk alone, Dee in Macro alone. Cy
calls the bot in two chats of the desk and one of Macro: each has a
conversation of its own, on a job chain of its own, and a chat's messages
reach no other's turn but as what the bot answered to them, within the desk
alone. The conversation for Macro's chat is a thread
of the desk that Bo, who cannot open that chat, finds through no reader, and
that stays nobody's once the bot is started over or moved.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import psycopg
import pytest
import pytest_asyncio
from fastapi import HTTPException

from tests.integration.drive_helpers import waiting_on_a_lock
from tests.integration.test_117_legacy_annotations_to_layers_migration import _alembic
from tests.integration.test_141_shared_workspaces_migration import scratch  # noqa: F401
from tests.integration.thread_fixtures import app_rows

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ORG = "org-wb"
CY, BO, DEE = "wb-cy", "wb-bo", "wb-dee"
DESK_HOLDER = "shared-00000000-0000-4000-8000-00000000d001"
MACRO_HOLDER = "shared-00000000-0000-4000-8000-00000000d002"


@pytest.fixture(autouse=True)
def _tuple_rows(patched_get_db_connection, monkeypatch):
    from src.server.database import automation, pool, thread_transcripts

    app_rows(monkeypatch)
    # These two read by position too, through names of their own.
    monkeypatch.setattr(automation, "get_db_connection", pool.get_db_connection)
    monkeypatch.setattr(thread_transcripts, "get_db_connection", pool.get_db_connection)


@pytest.fixture(autouse=True)
def seats(monkeypatch):
    """Everyone of the one organization, with workspace bots on."""
    from src.server.services import account, membership
    from src.server.services.bots import seats as bot_seats
    from src.server.services.bots import shared_calls
    from src.server.services.shared_workspaces import access
    from src.server.services.thread_posts import service

    known = {who: access.Seat(ORG) for who in (CY, BO, DEE)}

    async def caller_seat(caller):
        return known.get(caller)

    monkeypatch.setattr(access, "caller_seat", caller_seat)
    monkeypatch.setattr(membership, "teams_door_open", lambda: True)
    monkeypatch.setattr(account, "active_in", AsyncMock(return_value=True))
    monkeypatch.setattr(bot_seats, "is_feature_enabled_system", lambda _feature: True)
    monkeypatch.setattr(bot_seats, "user_feature_enabled", AsyncMock(return_value=True))
    monkeypatch.setattr(shared_calls, "deployment_on", lambda: True)
    monkeypatch.setattr(shared_calls, "org_allows", AsyncMock(return_value=True))
    monkeypatch.setattr(service, "publish_user_event", AsyncMock())
    monkeypatch.setattr(service, "_nudge", lambda: None)
    return known


async def _seed(conn) -> SimpleNamespace:
    from src.server.database import bots as bots_db

    desk, macro = str(uuid.uuid4()), str(uuid.uuid4())
    chats = {name: str(uuid.uuid4()) for name in ("one", "two", "macro")}
    bot = str(uuid.uuid4())
    async with conn.cursor() as cur:
        for uid in (CY, BO, DEE):
            await cur.execute("INSERT INTO users (user_id, name) VALUES (%s, %s)", (uid, uid))
        for ws, holder, name, members in (
            (desk, DESK_HOLDER, "Semis", (CY, BO)), (macro, MACRO_HOLDER, "Macro", (CY, DEE)),
        ):
            await cur.execute(
                "INSERT INTO users (user_id, name, auth_provider) VALUES (%s, %s, 'shared_workspace')",
                (holder, name),
            )
            await cur.execute(
                "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
                " VALUES (%s, %s, %s, %s, 'running')",
                (ws, holder, name, name.lower()),
            )
            await cur.execute(
                "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by,"
                " bot_outside_calls, member_bots, share_out) VALUES (%s, %s, %s, %s, TRUE, TRUE, 'members')",
                (ws, holder, ORG, CY),
            )
            for uid in members:
                await cur.execute(
                    "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by)"
                    " VALUES (%s, %s, 'member', %s)",
                    (ws, uid, CY),
                )
        for index, (name, ws) in enumerate((("one", desk), ("two", desk), ("macro", macro))):
            await cur.execute(
                "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
                " current_status, thread_index, title, created_by, workspace_shared_at, group_chat)"
                " VALUES (%s, %s, 'completed', %s, %s, %s, now(), TRUE)",
                (chats[name], ws, index, f"Orchid {name}", CY),
            )
    async with conn.transaction():
        await bots_db.insert_bot(
            conn, bot_id=bot, user_id=DESK_HOLDER, name="Orchid desk", handle="desk",
            description="Answer the desk.", reach="workspace", workspace_id=desk, settings={},
            keeps_description=False, created_by=CY, llm_model="m-1",
        )
    return SimpleNamespace(
        desk=desk, macro=macro, bot=bot, one=chats["one"], two=chats["two"],
        chat_macro=chats["macro"],
    )


@pytest_asyncio.fixture
async def s(patched_get_db_connection, cleanup_tables):
    async with patched_get_db_connection() as conn:
        return await _seed(conn)


async def _call(s, chat: str, text: str = "hi @desk", caller: str = CY) -> str:
    from src.server.models.thread_post import ThreadPostIn
    from src.server.services.thread_posts.service import post_as_member

    posted = await post_as_member(caller, chat, ThreadPostIn(text=text, bot_ids=[s.bot]))
    return posted.post.post_id


async def _status(check) -> tuple[int, object]:
    try:
        await check
    except HTTPException as e:
        return e.status_code, (e.detail.get("type") if isinstance(e.detail, dict) else e.detail)
    return 200, None


async def _rows(sql: str, *params) -> list[dict]:
    from src.server.database import pool
    from psycopg.rows import dict_row

    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(sql, params)
        return [dict(r) for r in await cur.fetchall()] if cur.description else []


async def _conversations(s) -> dict[str, dict]:
    """The bot's conversation for each chat that has one, by the chat."""
    rows = await _rows(
        "SELECT conversation_thread_id::text AS id, bot_chat_id::text AS chat, workspace_id::text"
        " AS ws, created_by, workspace_shared_at IS NOT NULL AS shared, llm_model"
        " FROM conversation_threads WHERE bot_id = %s AND bot_role = 'conversation'",
        s.bot,
    )
    return {r["chat"]: r for r in rows}


async def _outside(s) -> str:
    """The bot's conversation for Macro's chat, once Cy called it there."""
    await _call(s, s.chat_macro)
    return (await _conversations(s))[s.chat_macro]["id"]


# -- one conversation per chat --------------------------------------------------


async def test_each_chat_is_answered_in_its_own_conversation_at_once(s):
    """Two chats, and a second call in the first: three jobs, of which the
    two chats' first are claimed together and the second waits its turn."""
    from src.server.database.runs.outbox import claim_outbox_jobs

    assert await _conversations(s) == {}
    first = await _call(s, s.one)
    other = await _call(s, s.two)
    again = await _call(s, s.one, "and @desk once more")
    outside = await _call(s, s.chat_macro)

    talks = await _conversations(s)
    assert set(talks) == {s.one, s.two, s.chat_macro}
    assert len({t["id"] for t in talks.values()}) == 3
    # All threads of the bot's own workspace, on its model, started by no one;
    # the one for another workspace's chat shared with nobody.
    assert {(t["ws"], t["llm_model"], t["created_by"]) for t in talks.values()} == {
        (s.desk, "m-1", None)
    }
    assert {c: t["shared"] for c, t in talks.items()} == {s.one: True, s.two: True, s.chat_macro: False}

    claimed = await claim_outbox_jobs(limit=10)
    assert {j["payload"]["post_id"]: str(j["conversation_thread_id"]) for j in claimed} == {
        first: talks[s.one]["id"], other: talks[s.two]["id"], outside: talks[s.chat_macro]["id"],
    }
    assert again not in {j["payload"]["post_id"] for j in claimed}


async def test_two_first_calls_in_one_chat_make_one_conversation(s):
    await asyncio.gather(*(_call(s, s.one, f"{n} @desk") for n in range(4)))
    jobs = await _rows("SELECT DISTINCT conversation_thread_id::text AS id FROM hook_outbox")
    assert [j["id"] for j in jobs] == [(await _conversations(s))[s.one]["id"]]


async def test_no_words_of_one_chat_reach_anothers_turn(s):
    """What each call's turn is told: its own chat's posts, none of the
    others', and for another workspace's chat that nothing can be saved."""
    from src.server.database.runs.outbox import claim_outbox_jobs
    from src.server.services.report_back.mention import OwedMention, mention_verdict

    words = {s.one: "alpha-margin", s.two: "beta-capex", s.chat_macro: "gamma-rates"}
    for chat, word in words.items():
        await _call(s, chat, f"{word} @desk")

    told = {}
    for job in await claim_outbox_jobs(limit=10):
        owed = await mention_verdict(job)
        assert isinstance(owed, OwedMention), owed
        # Runs in the bot's workspace, as the caller.
        assert (owed.workspace_id, owed.user_id) == (s.desk, CY)
        told[job["payload"]["source_thread_id"]] = owed.text
    assert set(told) == set(words)
    for chat, text in told.items():
        assert {w for w in words.values() if w in text} == {words[chat]}
        assert ("cannot save files or memory or run code" in text) == (chat == s.chat_macro)


async def _took_and_answered(s, chat: str, text: str, reply: str, turn: int) -> str:
    """A call in ``chat`` that a run of the bot's conversation there took and
    answered."""
    desk = chat != s.chat_macro
    call = await _call(s, chat, text)
    await _ran(call, turn=turn)
    await _answer(
        s, chat, call, reply, ws=s.desk if desk else s.macro,
        holder=DESK_HOLDER if desk else MACRO_HOLDER,
    )
    return call


async def _told(s, chat: str, text: str = "hi @desk", *, delivered: bool = False) -> str:
    """What the bot's turn is told of a new call in ``chat``; with
    ``delivered``, a run took it with the stamp its START writes."""
    from src.server.services.report_back.mention import OwedMention, mention_verdict, run_metadata

    call = await _call(s, chat, text)
    (job,) = await _rows(
        "SELECT * FROM hook_outbox WHERE payload->>'post_id' = %s", call
    )
    owed = await mention_verdict(job)
    assert isinstance(owed, OwedMention), owed
    if delivered:
        run, talk = str(uuid.uuid4()), job["conversation_thread_id"]
        await _rows(
            "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id,"
            " turn_index, status, metadata, created_at) VALUES (%s, %s, (SELECT count(*)::int FROM"
            " conversation_responses WHERE conversation_thread_id = %s), 'in_progress', %s, now())",
            run, talk, talk, json.dumps(run_metadata(owed.report)),
        )
        await _rows(
            "UPDATE conversation_responses SET status = 'completed'"
            " WHERE conversation_response_id = %s", run,
        )
    return owed.text


async def test_what_it_answered_reaches_its_workspaces_other_chats_once(s):
    """A call in one chat of the desk is told what the bot answered in the
    other, and the next one there only what is new since; Macro's chat is
    told none of it, and nothing it says is told in the desk."""
    await _took_and_answered(s, s.one, "alpha-margin? @desk", "alpha-reply", 0)
    await _took_and_answered(s, s.chat_macro, "gamma? @desk", "gamma-reply", 0)
    # Told until a turn takes it, then only what is newer, whenever its call
    # was posted.
    for delivered in (False, True):
        text = await _told(s, s.two, delivered=delivered)
        assert "alpha-margin?" in text and "alpha-reply" in text and "Orchid one" in text
        assert "gamma" not in text
    assert "alpha" not in await _told(s, s.chat_macro)
    # Its own chat is in its messages, not among the others.
    assert "your_other_group_chats" not in await _told(s, s.one)

    assert "your_other_group_chats" not in await _told(s, s.two, delivered=True)
    waiting = await _call(s, s.two, "waiting @desk")
    await _took_and_answered(s, s.one, "delta? @desk", "delta-reply", 1)
    (job,) = await _rows("SELECT * FROM hook_outbox WHERE payload->>'post_id' = %s", waiting)
    from src.server.services.report_back.mention import mention_verdict

    late = (await mention_verdict(job)).text
    assert "delta-reply" in late and "alpha" not in late


async def test_a_call_joining_a_live_turn_leaves_the_other_chats_to_the_next(s):
    """Only a turn's own stamp keeps how far it was told, so a call that
    joined one and brought them too would leave them to be told again."""
    from src.server.contracts.group_chat import GroupBot
    from src.server.services.report_back.mention import live_verdict

    await _took_and_answered(s, s.one, "alpha? @desk", "alpha-reply", 0)
    joining = await _call(s, s.two, "one more @desk")
    (job,) = await _rows("SELECT * FROM hook_outbox WHERE payload->>'post_id' = %s", joining)
    live = GroupBot(s.bot, DESK_HOLDER, workspace_id=s.desk, caller=CY, shared=True)
    joined = await live_verdict(job, live)
    assert "one more" in joined.text and "alpha-reply" not in joined.text
    assert joined.report.recalled_to is None
    assert "alpha-reply" in await _told(s, s.two, delivered=True)
    assert "alpha-reply" not in await _told(s, s.two)


async def test_a_bot_started_over_brings_nothing_from_before(s):
    await _took_and_answered(s, s.one, "alpha? @desk", "alpha-reply", 0)
    assert "alpha-reply" in await _told(s, s.two)
    await _rows(
        "UPDATE conversation_threads SET bot_id = NULL, bot_role = NULL, archived_at = now()"
        " WHERE bot_id = %s AND bot_chat_id IS NOT NULL", s.bot,
    )
    await _call(s, s.one, "again @desk")
    assert "alpha" not in await _told(s, s.two)


async def test_a_busy_chat_does_not_crowd_out_the_others(s):
    from src.server.services.thread_posts.history import ELSEWHERE_PER_CHAT

    for n in range(ELSEWHERE_PER_CHAT + 2):
        await _took_and_answered(s, s.one, f"q{n} @desk", f"reply-{n}.", n)
    text = await _told(s, s.two)
    shown = [n for n in range(ELSEWHERE_PER_CHAT + 2) if f"reply-{n}." in text]
    # The newest, oldest first.
    assert shown == [ELSEWHERE_PER_CHAT, ELSEWHERE_PER_CHAT + 1]


async def test_a_persons_bot_keeps_one_conversation(s, patched_get_db_connection):
    from src.server.database import bots as bots_db
    from src.server.database.conversation.threads_write import BotConversation, create_thread

    own, mine = str(uuid.uuid4()), str(uuid.uuid4())
    await _rows(
        "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
        " VALUES (%s, %s, 'Mine', 'mine', 'running')", own, CY,
    )
    async with patched_get_db_connection() as conn, conn.transaction():
        await bots_db.insert_bot(
            conn, bot_id=mine, user_id=CY, name="Mira", handle="mira", description="Mine.",
            reach="workspace", workspace_id=own, settings={}, keeps_description=False,
        )
        await create_thread(
            conversation_thread_id=str(uuid.uuid4()), workspace_id=own,
            current_status="completed", title="Mira", bot=BotConversation(mine), conn=conn,
        )
    with pytest.raises(psycopg.errors.UniqueViolation):
        await create_thread(
            conversation_thread_id=str(uuid.uuid4()), workspace_id=own,
            current_status="completed", title="Mira", bot=BotConversation(mine),
        )


# -- who reads one for another workspace's chat ---------------------------------


async def _found_by(who: str, s, thread: str, monkeypatch) -> dict[str, bool]:
    """Whether each reader hands ``who`` the desk's thread ``thread``."""
    from harness.core.paths import SandboxLayout
    from src.server.app.threads.crud import get_thread
    from src.server.database.conversation import thread_reach
    from src.server.database.conversation import viewer_threads as lists
    from src.server.database.search.read import search_threads
    from src.server.database.search.scope import Scope
    from src.server.ports import thread_lifecycle_feed
    from src.server.services import thread_feed
    from src.server.services.livefs.history_files import (
        TranscriptFiles,
        private_thread_history,
    )
    from src.server.services.shared_workspaces import feed
    from src.server.services.shared_workspaces.access import thread_titles

    has = lambda rows: thread in {str(r["conversation_thread_id"]) for r in rows}  # noqa: E731
    page, total = await lists.workspace_threads_for_member(s.desk, who)
    assert total == len(page)
    recents, _ = await lists.threads_with_shared(who, [s.desk])
    snapshot, _ = await lists.shared_lifecycle_rows(who, [s.desk])
    found = await search_threads(Scope(who, shared=[s.desk]), ["Orchid"], limit=50)
    route = TranscriptFiles(s.desk, SandboxLayout.for_root("/home/daytona").for_workspace("semis"))

    sent: list[dict] = []

    async def publish(_channel, message):
        sent.append(json.loads(message))

    monkeypatch.setattr(
        thread_lifecycle_feed, "get_cache_client",
        lambda: SimpleNamespace(enabled=True, client=SimpleNamespace(publish=publish)),
    )
    await thread_feed.publish_thread_title(
        user_id=None, thread_id=thread, workspace_id=s.desk, title="Orchid", shared_org=ORG
    )
    listening = await feed.SharedFeed.open(who)
    told = [f for e in sent for f in await listening.on_event(dict(e))]
    return {
        "workspace": has(page),
        "recents": has(recents),
        "snapshot": has(snapshot),
        "search": thread in {m.thread_id for m in found},
        "by_id": (await _status(get_thread(thread, who)))[0] == 200,
        "titles": thread in await thread_titles(who, [thread]),
        "folder": thread[:8] not in await thread_reach.unreached_folders(s.desk, who, [thread[:8]]),
        "transcript": any(f"/{thread[:8]}/" in p for p in await route.aglob_paths("**/*")),
        "own_transcript": await private_thread_history(s.desk, "semis", thread, who) is not None,
        "feed": bool(told),
    }


async def _finish_a_turn(thread: str) -> str:
    run = str(uuid.uuid4())
    await _rows(
        "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id,"
        " turn_index, status, created_at, user_id) VALUES (%s, %s, 0, 'in_progress', now(), %s)",
        run, thread, CY,
    )
    await _rows(
        "UPDATE conversation_responses SET status = 'completed' WHERE conversation_response_id = %s",
        run,
    )
    await _rows(
        "INSERT INTO thread_transcripts (conversation_thread_id, prefix, fingerprint)"
        " VALUES (%s, 'turns', 'f') ON CONFLICT DO NOTHING", thread,
    )
    await _rows(
        "INSERT INTO thread_transcript_files (conversation_thread_id, prefix, path, user_id, sha256,"
        " byte_len, content) VALUES (%s, 'turns', 'turns/0001.jsonl', %s, %s, 2, '{}')"
        " ON CONFLICT DO NOTHING", thread, DESK_HOLDER, "0" * 64,
    )
    return run


async def test_every_reader_keeps_an_outside_conversation_from_everyone(s, monkeypatch):
    """Lists, search, titles, the folder, transcripts and the feed answer as
    if it were not there, for Cy as for Bo: Cy, who can open the chat too,
    reads it by its id alone. The desk's own chat's conversation, read the
    same way, is there for both."""
    from src.server.app.threads.crud import get_thread

    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    for thread in (outside, inside):
        await _finish_a_turn(thread)

    for who in (CY, BO):
        found = await _found_by(who, s, outside, monkeypatch)
        assert found == {**dict.fromkeys(found, False), "by_id": who == CY}, who
        # The same readers do find a thread that is the desk's to read.
        found = await _found_by(who, s, inside, monkeypatch)
        # The two thread lists and search leave out every bot's conversation.
        left_out = dict.fromkeys(("own_transcript", "workspace", "recents", "search"), False)
        assert found == {**dict.fromkeys(found, True), **left_out}, who
    chat = (await get_thread(outside, CY)).bot_chat
    assert (chat.thread_id, chat.title, chat.workspace_name) == (s.chat_macro, "Orchid macro", "Macro")


async def test_a_bots_work_for_a_chat_is_searched_only_inside_itself(s, monkeypatch):
    """Search across threads finds what a bot answered as the chat's post, not
    in the conversation behind it. Find inside one works for whoever may open
    it, which for another workspace's chat takes both workspaces, and no other
    search is let in by it."""
    from src.server.services.search import query, spelling

    async def as_typed(_q, _scope):
        return None

    monkeypatch.setattr(spelling, "corrected", as_typed)
    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    for thread in (outside, inside):
        await _rows(
            "INSERT INTO thread_search_turns (conversation_thread_id, turn_index,"
            " conversation_response_id, attempt_no, user_text, answer_text, turn_at, read_at)"
            " VALUES (%s, 0, %s, 1, '', 'the heron margin', now(), now())",
            thread, await _finish_a_turn(thread),
        )

    async def finds(who: str, thread: str | None = None) -> set[str]:
        shared = [s.desk, s.macro] if who == CY else [s.desk]
        hits = await query.search(
            who, "heron", kinds=["threads", "turns"], limit=20, thread_id=thread, shared=shared
        )
        return {h.thread_id for h in [*hits.threads, *hits.turns]}

    async def previews(who: str, thread: str) -> bool:
        shared = [s.desk, s.macro] if who == CY else [s.desk]
        return await query.preview(who, thread, 0, shared=shared) is not None

    for who in (CY, BO):
        assert await finds(who) == set(), who
        assert await finds(who, inside) == {inside} and await previews(who, inside), who
    assert await finds(CY, outside) == {outside} and await previews(CY, outside)
    assert await finds(BO, outside) == set() and not await previews(BO, outside)
    # Off the chat's workspace, the door closes to Cy as well.
    await _rows(
        "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s", s.macro, CY
    )
    assert await finds(CY, outside) == set() and not await previews(CY, outside)


async def test_comments_on_a_file_it_made_for_a_chat_go_past_that_conversation(s):
    """Only the chat's calls run there, so a comment sent to it would be
    refused: it is no file's destination, while the reader's own private chat
    with the bot is one."""
    from src.server.database import artifacts

    await _call(s, s.one)
    worked_in = (await _conversations(s))[s.one]["id"]
    private = str(uuid.uuid4())
    await _rows(
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status,"
        " thread_index, title, created_by, bot_id, bot_role, bot_member_id)"
        " VALUES (%s, %s, 'completed', 90, 'Orchid desk', %s, %s, 'conversation', %s)",
        private, s.desk, CY, s.bot, CY,
    )
    record = await artifacts.record_creator(
        workspace_id=s.desk, path="cycle.md", thread_id=worked_in
    )
    who = {"user_id": DESK_HOLDER, "artifact_id": record.artifact_id, "caller": CY}

    found = await artifacts.destinations(**who, beside_thread_id=None, with_bots=True)
    assert found.creator is not None and not found.creator.usable
    assert found.default == (None, "new")
    offered = await artifacts.destination_threads(**who, query=None, limit=20)
    assert {t.thread_id for t in offered} == {private}
    with pytest.raises(artifacts.DestinationUnavailable):
        await artifacts.bind(**who, thread_id=worked_in)


async def test_the_one_door_asks_for_both_workspaces_now(s, seats):
    from src.server.services.shared_workspaces.access import ThreadWatch, thread_access

    outside = await _outside(s)
    not_found = (404, "Thread not found")
    assert await _status(thread_access(outside, CY)) == (200, None)
    # Bo reaches the desk alone, Dee the chat alone.
    assert await _status(thread_access(outside, BO)) == not_found
    assert await _status(thread_access(outside, DEE)) == not_found

    watch = ThreadWatch(outside, CY, _rule_checked=float("-inf"))
    assert await watch.ok()
    await _rows(
        "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s", s.macro, CY
    )
    # An open stream ends at its next whole recheck, and a new read finds
    # nothing.
    watch = ThreadWatch(outside, CY, _checked=float("-inf"))
    assert not await watch.ok()
    assert await _status(thread_access(outside, CY)) == not_found


async def test_a_calls_turn_starts_there_and_not_once_the_bot_is_off_it(s):
    """START checks the thread rule under its lock, which hides the thread
    from its own caller: only a live conversation's call gets past it."""
    from tests.integration.test_shared_thread_privacy_db import _start

    outside = await _outside(s)
    await _start(outside, CY)
    await _rows("UPDATE conversation_responses SET status = 'completed'")
    await _rows("DELETE FROM hook_outbox")
    await _started_over(s)
    assert await _status(_start(outside, CY)) == (404, "Thread not found")


async def test_a_deleted_chat_or_workspace_closes_the_door(s):
    from src.server.services.shared_workspaces.access import thread_access

    outside = await _outside(s)
    await _rows("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", s.macro)
    assert await _status(thread_access(outside, CY)) == (404, "Thread not found")
    await _rows("UPDATE workspaces SET status = 'running' WHERE workspace_id = %s", s.macro)
    await _rows("DELETE FROM conversation_threads WHERE conversation_thread_id = %s", s.chat_macro)
    assert await _status(thread_access(outside, CY)) == (404, "Thread not found")


async def test_it_is_neither_forked_nor_shared_by_link_nor_typed_in(s):
    from src.server.app.threads.fork import fork_thread_endpoint, start_side_chat
    from src.server.app.threads.sharing import get_thread_share
    from src.server.database.conversation.threads_read import get_thread_by_share_token
    from src.server.database.conversation.threads_write import update_thread_sharing
    from src.server.models.conversation import ThreadForkRequest
    from src.server.services.shared_workspaces.access import turn_access

    outside = await _outside(s)
    person = lambda who: SimpleNamespace(user_id=who, computer_id=None)  # noqa: E731
    fork = ThreadForkRequest(cut="through_turn", turn_index=0)
    for who, want in ((BO, (404, "Thread not found")), (CY, (409, "bot_chat_conversation"))):
        assert await _status(fork_thread_endpoint(outside, fork, person(who))) == want
        assert await _status(start_side_chat(outside, person(who), None)) == want
        assert await _status(turn_access(outside, who)) == want
    assert await _status(get_thread_share(outside, BO)) == (404, "Thread not found")
    # No write turns a link on, and one turned on anyway opens nothing.
    assert await update_thread_sharing(outside, True) is None
    await _rows(
        "UPDATE conversation_threads SET is_shared = TRUE, share_token = 'tok-outside'"
        " WHERE conversation_thread_id = %s", outside,
    )
    assert await get_thread_by_share_token("tok-outside") is None


async def _started_over(s) -> None:
    from src.server.database import pool, shared_bots

    async with pool.get_db_connection() as conn, conn.transaction():
        await shared_bots.reset_chats(conn, s.bot, DESK_HOLDER)


async def _moved(s) -> None:
    from src.server.database import pool, shared_bots

    async with pool.get_db_connection() as conn, conn.transaction():
        await shared_bots.move_bot(conn, s.bot, DESK_HOLDER, s.macro, MACRO_HOLDER)


async def _deleted(s) -> None:
    from src.server.database import bots as bots_db

    await bots_db.delete_bot(s.bot, DESK_HOLDER)


@pytest.mark.parametrize("ended", [_started_over, _moved, _deleted])
async def test_once_the_bot_is_off_it_no_one_reads_it_or_becomes_its_starter(s, monkeypatch, ended):
    from src.server.database.conversation.senders import stamp_thread_creator
    from src.server.database.conversation.thread_reach import private_to, thread_audience
    from src.server.services.shared_workspaces.access import thread_access

    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    for thread in (outside, inside):
        await _finish_a_turn(thread)
    await _rows("DELETE FROM hook_outbox")

    await ended(s)
    assert await _conversations(s) == {}
    for thread in (outside, inside):
        (row,) = await _rows(
            "SELECT created_by, archived_at IS NOT NULL AS archived FROM conversation_threads"
            " WHERE conversation_thread_id = %s", thread,
        )
        assert row == {"created_by": None, "archived": True}
    # What keeps it from them is the thread's own rule, not the archive.
    await _rows("UPDATE conversation_threads SET archived_at = NULL")
    for who in (CY, BO):
        await stamp_thread_creator(outside, who)
        assert await _status(thread_access(outside, who)) == (404, "Thread not found")
        found = await _found_by(who, s, outside, monkeypatch)
        assert found == dict.fromkeys(found, False), who
        # The work for the desk's own chats stays the desk's to read, and out
        # of search, which finds it in the chat.
        found = await _found_by(who, s, inside, monkeypatch)
        assert found == {**dict.fromkeys(found, True), "own_transcript": False, "search": False}, who
    # Its events are addressed to nobody, which None would not say.
    assert await private_to(outside) == "" and (await thread_audience(outside))[1] == ""
    (row,) = await _rows(
        "SELECT created_by FROM conversation_threads WHERE conversation_thread_id = %s", outside
    )
    assert row["created_by"] is None


# -- a reset and a move against a call --------------------------------------------
# On the session's event loop, where the pool can open a second connection: on
# one, the two sides queue for it and never meet at the bot's lock. In a task
# group, so a side a failed test leaves behind doesn't keep its locks.


async def _held(work, test_pool, holding: asyncio.Event):
    """``work`` in a transaction that sets ``holding`` once it has its locks,
    and stays open until another session waits on one of them."""
    from src.server.database import pool

    async with pool.get_db_connection() as conn, conn.transaction():
        done = await work(conn)
        holding.set()
        await waiting_on_a_lock(test_pool, conn)
        return done


def _reset(s):
    from src.server.database import shared_bots

    return lambda conn: shared_bots.reset_chats(conn, s.bot, DESK_HOLDER)


def _move(s):
    from src.server.database import shared_bots

    return lambda conn: shared_bots.move_bot(conn, s.bot, DESK_HOLDER, s.macro, MACRO_HOLDER)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("change", [_reset, _move], ids=["reset", "move"])
async def test_a_call_that_holds_the_bot_first_is_never_dropped(
    s, test_db_pool, monkeypatch, change
):
    """The reset or the move waits for the post to commit, then finds its
    call and is refused."""
    from src.server.database import pool, shared_bots, thread_posts

    enqueue = thread_posts._enqueue_mention
    holding = asyncio.Event()

    async def held(cur, *args, **kwargs):
        filed = await enqueue(cur, *args, **kwargs)
        holding.set()
        await waiting_on_a_lock(test_db_pool, cur.connection)
        return filed

    monkeypatch.setattr(thread_posts, "_enqueue_mention", held)
    async with asyncio.TaskGroup() as sides:
        sides.create_task(_call(s, s.one))
        await holding.wait()
        with pytest.raises(shared_bots.BotBusy):
            async with pool.get_db_connection() as conn, conn.transaction():
                await change(s)(conn)
    talk = (await _conversations(s))[s.one]["id"]
    (job,) = await _rows("SELECT conversation_thread_id::text AS id, status FROM hook_outbox")
    assert job == {"id": talk, "status": "pending"}


@pytest.mark.asyncio(loop_scope="session")
async def test_a_call_waiting_on_a_reset_starts_a_new_conversation(s, test_db_pool):
    await _call(s, s.one)
    old = (await _conversations(s))[s.one]["id"]
    await _rows("DELETE FROM hook_outbox")

    holding = asyncio.Event()
    async with asyncio.TaskGroup() as sides:
        reset = sides.create_task(_held(_reset(s), test_db_pool, holding))
        await holding.wait()
        sides.create_task(_call(s, s.one))
    assert [o["thread_id"] for o in reset.result()] == [old]
    new = (await _conversations(s))[s.one]["id"]
    assert new != old
    (job,) = await _rows("SELECT conversation_thread_id::text AS id FROM hook_outbox")
    assert job["id"] == new


@pytest.mark.asyncio(loop_scope="session")
async def test_a_call_waiting_on_a_move_is_judged_where_the_bot_lives_now(s, test_db_pool):
    """Cy reaches both, so the desk's chat is now another workspace's chat
    to the bot: its conversation is made there, and shared with nobody."""
    holding = asyncio.Event()
    async with asyncio.TaskGroup() as sides:
        move = sides.create_task(_held(_move(s), test_db_pool, holding))
        await holding.wait()
        call = sides.create_task(_status(_call(s, s.one)))
    assert move.result() == []
    status, _ = call.result()
    talks = await _conversations(s)
    if status == 200:
        assert (talks[s.one]["ws"], talks[s.one]["shared"]) == (s.macro, False)
    else:
        assert status == 409 and talks == {}


# -- the calls page ---------------------------------------------------------------


async def _answer(s, chat: str, post: str, text: str, *, ws: str, holder: str) -> None:
    from src.server.contracts.group_chat import GroupBot
    from src.server.database import thread_posts as posts_db

    # A post in another workspace's chat holds both at the revisions it was let in at.
    held = await _rows(
        "SELECT workspace_id::text AS ws, access_revision AS at FROM shared_workspaces"
        " WHERE workspace_id = ANY(%s::uuid[])", [s.desk, ws],
    ) if ws != s.desk else []
    await posts_db.write_post(posts_db.NewPost(
        thread_id=chat, workspace_id=ws,
        author=GroupBot(s.bot, DESK_HOLDER, s.desk, answers=post, caller=CY, shared=True),
        reach=posts_db.Reach(
            holder, ORG, (), user_id=CY, revisions={r["ws"]: r["at"] for r in held}
        ), text=text,
    ))


async def _ran(post: str, status: str = "completed", turn: int = 0) -> None:
    """The call's job as it is once a turn ``status`` took it."""
    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id, conversation_thread_id::text AS thread FROM hook_outbox"
        " WHERE payload->>'post_id' = %s", post,
    )
    run = str(uuid.uuid4())
    await _rows(
        "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id,"
        " turn_index, status, created_at) VALUES (%s, %s, %s, 'in_progress', now())",
        run, job["thread"], turn,
    )
    if status != "in_progress":
        await _rows(
            "UPDATE conversation_responses SET status = %s WHERE conversation_response_id = %s",
            status, run,
        )
    await _rows("UPDATE thread_post_calls SET run_id = %s WHERE post_id = %s", run, post)
    await _rows(
        "UPDATE hook_outbox SET payload = payload || jsonb_build_object('dispatched_run_id', %s::text),"
        " status = %s WHERE hook_outbox_id = %s",
        run, "claimed" if status == "in_progress" else "done", job["id"],
    )


async def _listed(s, who: str, **page):
    from src.server.services.bots import shared
    from src.server.services.bots.shared_rights import Viewer

    viewer = Viewer(who, SimpleNamespace(
        org=SimpleNamespace(id=ORG, admin=False), account=SimpleNamespace(teams=())
    ))
    return await shared.list_calls(viewer, s.bot, **{"before": None, "limit": 30, **page})


async def test_the_calls_page_holds_what_the_viewer_reaches_before_it_is_cut(s):
    """Macro's calls are the newest: a page of two for Bo is still two, says
    nothing of them, and its cursor names a call he can read."""
    one = await _call(s, s.one, "first @desk")
    two = await _call(s, s.two, "second @desk")
    three = await _call(s, s.one, "third @desk")
    macro = [await _call(s, s.chat_macro, f"rates {n} @desk") for n in range(3)]

    page, cursor = await _listed(s, BO, limit=2)
    assert [c["post_id"] for c in page] == [three, two] and cursor
    rest, end = await _listed(s, BO, limit=2, before=cursor)
    assert [c["post_id"] for c in rest] == [one] and end is None

    page, _ = await _listed(s, CY)
    assert [c["post_id"] for c in page] == [*reversed(macro), three, two, one]
    assert [c["outside"] for c in page] == [True] * 3 + [False] * 3
    assert await _status(_listed(s, DEE)) == (404, "bot_not_found")
    assert await _status(_listed(s, BO, before="nope")) == (422, "invalid_cursor")


async def test_each_call_says_what_became_of_it(s):
    queued = await _call(s, s.two, "queued @desk")
    running = await _call(s, s.chat_macro, "running @desk")
    await _ran(running, "in_progress")
    answered = await _call(s, s.one, "answered @desk")
    await _answer(s, s.one, answered, "Margins rose.", ws=s.desk, holder=DESK_HOLDER)
    await _ran(answered)
    silent = await _call(s, s.one, "silent @desk")
    await _ran(silent, "error", turn=1)
    refused = await _call(s, s.one, "refused @desk")
    await _rows(
        "UPDATE thread_post_calls SET refusal = '{\"type\": \"quota\", \"message\": \"No credits\"}'"
        " WHERE post_id = %s", refused,
    )
    lost = await _call(s, s.one, "lost @desk")
    await _rows("DELETE FROM hook_outbox WHERE payload->>'post_id' = %s", lost)

    talks = await _conversations(s)
    page, _ = await _listed(s, CY)
    calls = {c["post_id"]: c for c in page}
    assert {p: calls[p]["status"] for p in calls} == {
        queued: "queued", running: "running", answered: "answered", silent: "failed",
        refused: "failed", lost: "dropped",
    }
    assert [a["text"] for a in calls[answered]["answers"]] == ["Margins rose."]
    assert calls[answered]["conversation_id"] == talks[s.one]["id"]
    assert calls[running]["conversation_id"] == talks[s.chat_macro]["id"]
    assert calls[lost]["conversation_id"] is None and calls[queued]["conversation_id"] is None
    # Why a call was refused is its caller's alone to read, in the chat.
    assert "No credits" not in str(calls[refused])

    # Its job purged with age, an answered call still says so; started over,
    # it names no conversation.
    await _rows("DELETE FROM hook_outbox")
    await _rows("UPDATE conversation_responses SET status = 'error' WHERE status = 'in_progress'")
    page, _ = await _listed(s, CY)
    old = {c["post_id"]: c for c in page}[answered]
    assert (old["status"], old["conversation_id"]) == ("answered", talks[s.one]["id"])
    await _started_over(s)
    page, _ = await _listed(s, CY)
    old = {c["post_id"]: c for c in page}[answered]
    assert (old["status"], old["conversation_id"]) == ("answered", None)


# -- the migration ------------------------------------------------------------------


async def _marks_in(c) -> list[tuple]:
    rows = await (await c.execute(
        "SELECT title, bot_id IS NOT NULL, bot_role FROM conversation_threads"
        " WHERE title LIKE 'bot%' ORDER BY title"
    )).fetchall()
    return [tuple(r) for r in rows]


async def test_the_migration_goes_down_over_a_bots_conversations_and_up_again(scratch):  # noqa: F811
    """A workspace bot with two chats' conversations and a private chat would
    break the old one-per-bot index: the downgrade takes the bot off them
    first, and leaves a person's bot's as it was."""
    await _alembic(scratch, "upgrade", "head")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ws, own = str(uuid.uuid4()), str(uuid.uuid4())
        await c.execute("INSERT INTO users (user_id) VALUES (%s), (%s)", (CY, DESK_HOLDER))
        for index, (w, owner) in enumerate(((ws, DESK_HOLDER), (own, CY))):
            await c.execute(
                "INSERT INTO workspaces (workspace_id, user_id, name, status)"
                " VALUES (%s, %s, %s, 'running')", (w, owner, f"w{index}"),
            )
        shared_bot, own_bot = str(uuid.uuid4()), str(uuid.uuid4())
        for bot, owner, w in ((shared_bot, DESK_HOLDER, ws), (own_bot, CY, own)):
            await c.execute(
                "INSERT INTO bots (bot_id, user_id, name, handle, description, reach, workspace_id)"
                " VALUES (%s, %s, 'Desk', 'desk', 'x', 'workspace', %s)", (bot, owner, w),
            )
        for index, (title, w, bot, member, chat) in enumerate((
            ("bot chat 1", ws, shared_bot, None, str(uuid.uuid4())),
            ("bot chat 2", ws, shared_bot, None, str(uuid.uuid4())),
            ("bot private", ws, shared_bot, CY, None),
            ("bot own", own, own_bot, None, None),
        )):
            await c.execute(
                "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
                " current_status, thread_index, title, bot_id, bot_role, bot_member_id, bot_chat_id)"
                " VALUES (%s, %s, 'completed', %s, %s, %s, 'conversation', %s, %s)",
                (str(uuid.uuid4()), w, index, title, bot, member, chat),
            )

    async def indexes(c) -> set[str]:
        rows = await (await c.execute(
            "SELECT indexname FROM pg_indexes WHERE indexname LIKE 'uq_threads_bot_%'"
        )).fetchall()
        return {r[0] for r in rows}

    new = {"uq_threads_bot_calls", "uq_threads_bot_member_chat", "uq_threads_bot_chat"}
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert await indexes(c) == new
    await _alembic(scratch, "downgrade", "188")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert await indexes(c) == {"uq_threads_bot_conversation"}
        assert await _marks_in(c) == [
            ("bot chat 1", False, None), ("bot chat 2", False, None),
            ("bot own", True, "conversation"), ("bot private", False, None),
        ]
    await _alembic(scratch, "upgrade", "head")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert await indexes(c) == new
        columns = await (await c.execute(
            "SELECT table_name || '.' || column_name FROM information_schema.columns"
            " WHERE (table_name, column_name) IN (('bots', 'llm_model'), ('bots', 'reasoning_effort'),"
            " ('conversation_threads', 'bot_chat_id'), ('conversation_threads', 'bot_member_id'))"
        )).fetchall()
        assert len(columns) == 4
