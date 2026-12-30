"""What a workspace bot's conversations keep in, on real rows of PostgreSQL.

A conversation for another workspace's chat saves nothing whoever builds an
agent for it: a turn, a turn a restart resumes, a summary between turns. A
turn in any of its conversations names only the chats the readers of that
conversation reach. A bot's own post holds what let it in to its commit, a
chat's delete takes the bot's conversations with it, and what became of a
call reads the same once its job is gone.
"""

from __future__ import annotations

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from tests.integration.test_141_shared_workspaces_migration import scratch  # noqa: F401
from tests.integration.test_workspace_bot_chats_db import (  # noqa: F401
    BO,
    CY,
    DEE,
    DESK_HOLDER,
    ORG,
    _call,
    _conversations,
    _deleted,
    _finish_a_turn,
    _listed,
    _moved,
    _outside,
    _rows,
    _started_over,
    _status,
    _tuple_rows,
    s,
    seats,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

#: A picture the user sent, as the thread's history holds it.
PICTURE = {
    "type": "image",
    "base64": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
    "mime_type": "image/png",
}


async def _off_it(_s) -> None:
    """The bot stays on the conversation."""


ENDINGS = [_off_it, _started_over, _moved, _deleted]
ENDING_IDS = ["on_it", "started_over", "moved", "deleted"]


# -- an outside conversation saves nothing, whoever builds for it ------------------


@pytest.fixture
def computer(monkeypatch):
    """The desk's computer as a build reads it; every write to it is recorded."""
    from src.server.handlers import thread_maintenance
    from src.server.services import agent_build
    from src.server.services.egress import direct_tools
    from src.server.services.workspace_manager import WorkspaceManager

    sandbox = MagicMock(working_dir="/home/daytona")
    sandbox.aupload_file_bytes = AsyncMock(return_value=True)
    sandbox.awrite_file_text = AsyncMock(return_value=True)
    sandbox.acreate_directory = AsyncMock(return_value=True)
    session = SimpleNamespace(sandbox=sandbox, computer_id="c-1", conversation_id="c-1")
    manager = MagicMock()
    manager.get_session_for_workspace = AsyncMock(return_value=session)
    manager.tool_view = MagicMock(
        return_value=SimpleNamespace(mcp_registry=None, turn_profile={})
    )
    monkeypatch.setattr(WorkspaceManager, "get_instance", classmethod(lambda _cls: manager))
    monkeypatch.setattr(direct_tools, "direct_tools_for_turn", AsyncMock(return_value=()))
    state = SimpleNamespace(
        values={"messages": [HumanMessage([{"type": "text", "text": "look"}, PICTURE])]}, config={}
    )
    built = AsyncMock(return_value=SimpleNamespace(aget_state=AsyncMock(return_value=state)))
    monkeypatch.setattr(agent_build, "build_agent_graph_with_session", built)
    monkeypatch.setattr(thread_maintenance, "turn_base_checkpoint_id", AsyncMock(return_value=None))
    monkeypatch.setattr(thread_maintenance, "home_runs_in", AsyncMock(side_effect=lambda _u, w, **_k: w))
    return SimpleNamespace(sandbox=sandbox, built=built)


async def _maintained(thread: str, held):
    """The agent a summary between turns builds for ``thread``, as Cy asks."""
    from src.server.handlers.thread_maintenance import _thread_agent
    from src.server.services.thread_agent import thread_route

    _row, route = await thread_route(thread, CY)
    return await _thread_agent(
        thread, "compact", config=SimpleNamespace(llm_client=None), checkpointer=MagicMock(),
        user_id=CY, held=held, route=route,
    )


@pytest.mark.parametrize("ended", ENDINGS, ids=ENDING_IDS)
async def test_a_summary_of_an_outside_conversation_puts_nothing_on_the_computer(s, computer, ended):  # noqa: F811
    from contextlib import AsyncExitStack

    from harness.agent.middleware.compaction.compact import aoffload_base64_content

    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    await _rows("DELETE FROM hook_outbox")
    await ended(s)

    async with AsyncExitStack() as held:
        agent = await _maintained(outside, held)
        assert agent.ceiling.saves_nothing and agent.backend.saves_nothing
        assert computer.built.await_args.kwargs["tool_ceiling"].saves_nothing
        await aoffload_base64_content(agent.backend, agent.messages, thread_id=agent.thread_id)
        for wrote in ("aupload_file_bytes", "awrite_file_text", "acreate_directory"):
            getattr(computer.sandbox, wrote).assert_not_awaited()

        # The desk's own chat's conversation saves its picture as any thread.
        agent = await _maintained(inside, held)
        assert not agent.backend.saves_nothing
        await aoffload_base64_content(agent.backend, agent.messages, thread_id=agent.thread_id)
        computer.sandbox.aupload_file_bytes.assert_awaited()


async def test_an_outside_conversation_is_never_compacted_while_idle(s, monkeypatch):  # noqa: F811
    from harness.config.agent import CompactionConfig
    from src.server.handlers import idle_compaction as handler
    from src.server.handlers.idle_compaction import _precheck, _Skip
    from src.server.services.idle_compaction import _arm

    outside = await _outside(s)
    run = await _finish_a_turn(outside)
    payload = {"thread_id": outside, "run_id": run, "user_id": CY, "workspace_id": s.desk}
    reason, _ = await _arm(outside, payload, CompactionConfig())
    assert reason == "outside_chat"
    assert await _rows("SELECT 1 FROM idle_compactions WHERE conversation_thread_id = %s", outside) == []
    # One an earlier build armed ends where it fires.
    monkeypatch.setattr(handler, "user_feature_enabled", AsyncMock(return_value=True))
    monkeypatch.setattr(handler, "_returned", AsyncMock(return_value=False))
    with pytest.raises(_Skip) as skipped:
        await _precheck({
            "thread_id": outside, "user_id": CY, "base_checkpoint_id": None, "armed_by_run_id": run,
        })
    assert skipped.value.reason == "outside_chat"


@pytest.mark.parametrize("ended", ENDINGS, ids=ENDING_IDS)
async def test_a_turn_a_restart_resumes_keeps_the_allowlist(s, ended):  # noqa: F811
    """The resuming turn names no call: what it may do is the thread's."""
    from src.server.database.conversation import get_thread_auth_meta
    from src.server.handlers.chat.request_prep import _read_prior_thread
    from src.server.services.agent_profiles import TurnBot, read_turn_scope

    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    for thread in (outside, inside):
        await _rows(
            "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id,"
            " turn_index, status, created_at, user_id) VALUES (%s, %s, 0, 'in_progress', now(), %s)",
            str(uuid.uuid4()), thread, CY,
        )
        await _rows("UPDATE conversation_responses SET status = 'interrupted'")
    await _rows("DELETE FROM hook_outbox")
    await ended(s)

    for thread, saves_nothing in ((outside, True), (inside, False)):
        prior = await _read_prior_thread(thread)
        bot = await TurnBot.read(prior.bot_id, user_id=DESK_HOLDER, chat=prior.chat)
        assert bot.scope.saves_nothing is saves_nothing
        scope = await read_turn_scope(await get_thread_auth_meta(thread), user_id=DESK_HOLDER)
        assert scope.saves_nothing is saves_nothing


async def test_a_folder_with_an_outside_conversation_in_it_is_unreached(s):  # noqa: F811
    """A NULL starter reads as nobody, beside a thread of the same prefix
    that everyone reads."""
    from src.server.database.conversation.thread_reach import unreached_folders

    outside = await _outside(s)
    twin = outside[:8] + str(uuid.uuid4())[8:]
    await _rows(
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status,"
        " thread_index, title, created_by, workspace_shared_at)"
        " VALUES (%s, %s, 'completed', 90, 'Twin', %s, now())", twin, s.desk, BO,
    )
    for who in (CY, BO):
        assert await unreached_folders(s.desk, who, [outside[:8]]) == {outside[:8]}


async def test_a_stream_there_asks_for_the_chat_at_the_membership_window(s):  # noqa: F811
    from src.server.services.shared_workspaces.access import ThreadWatch

    outside = await _outside(s)
    await _rows(
        "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s", s.macro, CY
    )
    assert await ThreadWatch(outside, CY, _rule_checked=float("-inf")).ok()
    assert not await ThreadWatch(outside, CY, _checked=float("-inf")).ok()
    # The thread's own rule still ends it within seconds.
    await _rows("DELETE FROM hook_outbox")
    await _started_over(s)
    assert not await ThreadWatch(outside, CY, _rule_checked=float("-inf")).ok()


# -- which chats a turn may name ----------------------------------------------------


async def _group_bot(s, conversation: str):  # noqa: F811
    """The bot as a turn of ``conversation`` posts, for Cy."""
    from dataclasses import replace

    from src.server.database.conversation import get_thread_auth_meta
    from src.server.services.agent_profiles import TurnBot

    bot = await TurnBot.of_thread(await get_thread_auth_meta(conversation), user_id=DESK_HOLDER)
    return replace(bot.bot.group_bot, workspace_id=s.desk, caller=CY, chat=bot.chat)


async def test_a_turn_names_only_chats_its_conversations_readers_reach(s):  # noqa: F811
    """Cy reaches Macro, and Bo, who reads the desk's conversations, does
    not: nothing of Macro's chat may land where Bo reads."""
    import json

    from src.server.services.shared_workspaces.access import thread_access
    from src.server.services.thread_handles import issue_new
    from src.tools.messaging.group_chat import post_to_group

    for chat, title in ((s.chat_macro, "Orchid macro"), (s.one, "Orchid one"), (s.two, "Orchid two")):
        await issue_new(chat, title)
    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    assert await _status(thread_access(inside, BO)) == (200, None)

    bot = await _group_bot(s, inside)
    text, artifact = await post_to_group(bot, f"group:{s.chat_macro}", "rates", None, "k-1")
    # The whole of what the conversation stores and replays to Bo.
    kept = text + json.dumps(artifact)
    assert "group_chat_not_found" in kept
    for word in ("macro", "Macro", "Orchid"):
        assert word not in kept
    assert await _rows("SELECT 1 FROM thread_posts WHERE thread_id = %s AND author_kind = 'bot'",
                       s.chat_macro) == []
    text, _ = await post_to_group(bot, f"group:{s.two}", "for the other chat", None, "k-2")
    assert text.startswith("status: sent")

    # For Macro's chat, that chat alone.
    bot = await _group_bot(s, outside)
    text, _ = await post_to_group(bot, f"group:{s.one}", "leak", None, "k-3")
    assert "group_chat_not_found" in text and "Orchid" not in text
    text, _ = await post_to_group(bot, f"group:{s.chat_macro}", "rates", None, "k-4")
    assert text.startswith("status: sent")

    # Cy's private chat is Cy's: both.
    private = str(uuid.uuid4())
    await _rows(
        "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status,"
        " thread_index, title, created_by, bot_id, bot_role, bot_member_id)"
        " VALUES (%s, %s, 'completed', 91, 'Desk', %s, %s, 'conversation', %s)",
        private, s.desk, CY, s.bot, CY,
    )
    bot = await _group_bot(s, private)
    for chat, key in ((s.chat_macro, "k-5"), (s.one, "k-6")):
        text, _ = await post_to_group(bot, f"group:{chat}", "hello", None, key)
        assert text.startswith("status: sent")


# -- what let a bot's post in holds to its commit -------------------------------------


async def _keep_in(s, share_out: str = "none") -> None:  # noqa: F811
    await _rows(
        "UPDATE shared_workspaces SET share_out = %s, access_revision = access_revision + 1"
        " WHERE workspace_id = %s", share_out, s.desk,
    )


@pytest.fixture
def stored(monkeypatch):
    """The files a bot's post stored, and those deleted again."""
    from src.server.database.thread_posts import NewFile
    from src.server.services.thread_posts import stored_files

    new = NewFile(str(uuid.uuid4()), "rates.csv", "text/csv", 3, content=b"a,b", source_path="r.csv")
    gone: list[str] = []

    async def discard(files):
        gone.extend(f.file_id for f in files)

    monkeypatch.setattr(stored_files, "bot_files", AsyncMock(return_value=[object()]))
    monkeypatch.setattr(stored_files, "store", AsyncMock(return_value=[new]))
    monkeypatch.setattr(stored_files, "discard", discard)
    return SimpleNamespace(file=new.file_id, gone=gone)


def _changed_before_the_write(monkeypatch, changes) -> None:
    """Each of ``changes`` commits between a verdict and the write after it."""
    from src.server.database import thread_posts as posts_db

    write, left = posts_db.write_post, list(changes)

    async def raced(post):
        if left:
            await left.pop(0)()
        return await write(post)

    monkeypatch.setattr(posts_db, "write_post", raced)


@pytest.mark.parametrize("files", [(), ("r.csv",)], ids=["text", "file"])
async def test_a_post_never_lands_after_share_out_was_narrowed(s, stored, monkeypatch, files):  # noqa: F811
    from src.server.services.thread_posts.service import BotMayNotPost, write_bot_post

    bot = await _group_bot(s, await _outside(s))
    _changed_before_the_write(monkeypatch, [lambda: _keep_in(s)])
    with pytest.raises(BotMayNotPost) as refused:
        await write_bot_post(bot, s.chat_macro, "rates", files=files)
    assert refused.value.reason == "not_seated"
    assert await _rows("SELECT 1 FROM thread_posts WHERE author_kind = 'bot'") == []
    assert stored.gone == ([stored.file] if files else [])


async def test_a_post_is_judged_once_more_and_then_refused(s, stored, monkeypatch):  # noqa: F811
    """A change that still lets it in costs nothing but the second look; a
    second one refuses it as it is, and deletes its file."""
    from src.server.services.thread_posts.service import BotMayNotPost, write_bot_post

    bot = await _group_bot(s, await _outside(s))
    still = lambda: _keep_in(s, "members")  # noqa: E731
    _changed_before_the_write(monkeypatch, [still])
    assert (await write_bot_post(bot, s.chat_macro, "rates")).created
    _changed_before_the_write(monkeypatch, [still, still])
    with pytest.raises(BotMayNotPost) as refused:
        await write_bot_post(bot, s.chat_macro, "again", files=("r.csv",))
    assert refused.value.reason == "access_changed"
    assert stored.gone == [stored.file]


async def _fallback(s, monkeypatch, post: str, conversation: str, text: str = "Rates rose."):  # noqa: F811
    from src.server.services.thread_posts import fallback

    monkeypatch.setattr(fallback, "_final_text", AsyncMock(return_value=text))
    await fallback.execute({
        "payload": {"run_id": str(uuid.uuid4()), "thread_id": conversation, "user_id": CY,
                    "post_id": post, "mixed": False},
    })
    return [r["text"] for r in await _rows("SELECT text FROM thread_posts WHERE author_kind = 'bot'")]


async def test_a_fallback_answer_holds_to_the_same_rule(s, monkeypatch):  # noqa: F811
    from src.server.services.thread_posts.service import BotMayNotPost

    post = await _call(s, s.chat_macro)
    outside = (await _conversations(s))[s.chat_macro]["id"]
    still = lambda: _keep_in(s, "members")  # noqa: E731
    with monkeypatch.context() as raced:
        _changed_before_the_write(raced, [still, still])
        # Nobody judged it as it is now, so its job asks again.
        with pytest.raises(BotMayNotPost):
            await _fallback(s, monkeypatch, post, outside)
    with monkeypatch.context() as raced:
        _changed_before_the_write(raced, [lambda: _keep_in(s)])
        assert await _fallback(s, monkeypatch, post, outside) == []
    await _keep_in(s, "members")
    assert await _fallback(s, monkeypatch, post, outside) == ["Rates rose."]


async def test_a_fallback_answers_only_from_the_conversation_for_its_chat(s, monkeypatch):  # noqa: F811
    post = await _call(s, s.chat_macro)
    await _call(s, s.one)
    talks = await _conversations(s)
    assert await _fallback(s, monkeypatch, post, talks[s.one]["id"]) == []
    assert await _fallback(s, monkeypatch, post, talks[s.chat_macro]["id"]) == ["Rates rose."]


# -- a deleted workspace's chat -------------------------------------------------------


async def test_a_deleted_workspaces_chat_is_no_thread_to_a_former_member(s):  # noqa: F811
    from src.server.models.thread_post import ThreadPostIn
    from src.server.services.shared_workspaces.access import standing
    from src.server.services.thread_posts import files, service

    post = await _call(s, s.one)
    await _rows("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", s.desk)
    gone = (404, "thread_not_found")
    some = str(uuid.uuid4())
    for read in (
        service.reach_chat(CY, s.one),
        files.file_link(CY, s.one, post, some),
        files.file_bytes(CY, s.one, post, some),
        service.post_as_member(CY, s.one, ThreadPostIn(text="hi")),
    ):
        status, kind = await _status(read)
        assert (status, kind) in {gone, (404, "Thread not found")}
    # A client still learns its workspace was deleted.
    assert await standing(s.desk, CY) == "deleted"


# -- a chat's delete -------------------------------------------------------------------


@pytest_asyncio.fixture
async def told(monkeypatch, test_db_pool):
    """What a delete tells after its commit: each thread with whom it is
    private to, and each folder pruned. Its checkpoints are the pool's."""
    from src.server import runtime
    from src.server.services import thread_delete

    events: list[tuple] = []

    async def deleted(*, thread_id, workspace_id, private_to, shared_org, **_kwargs):
        events.append((thread_id, workspace_id, private_to, shared_org))

    monkeypatch.setattr(runtime, "checkpointer", AsyncPostgresSaver(test_db_pool))
    monkeypatch.setattr(thread_delete, "publish_thread_deleted", deleted)
    pruned = MagicMock()
    monkeypatch.setattr(thread_delete, "prune_thread_dirs_soon", pruned)
    return SimpleNamespace(events=events, pruned=pruned)


async def _checkpointed(thread: str) -> None:
    await _rows(
        "INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata)"
        " VALUES (%s, '', '1', '{}', '{}')", thread,
    )


async def _left(*threads: str) -> tuple[int, int, int, int]:
    """How many rows, checkpoints, jobs and transcripts of ``threads`` there are."""
    counts = []
    for table, column in (
        ("conversation_threads", "conversation_thread_id"), ("checkpoints", "thread_id"),
        ("hook_outbox", "conversation_thread_id"),
        ("thread_transcript_files", "conversation_thread_id"),
    ):
        (row,) = await _rows(
            f"SELECT count(*) AS n FROM {table} WHERE {column}::text = ANY(%s)", list(threads)
        )
        counts.append(row["n"])
    return tuple(counts)


@pytest.mark.parametrize("ended", ENDINGS[:3], ids=ENDING_IDS[:3])
async def test_a_chats_delete_takes_every_conversation_made_for_it(s, told, ended):  # noqa: F811
    """One the bot was taken off included, whatever the bot; the other
    chats' stay, and so does the bot's workspace."""
    from src.server.services.thread_delete import delete_user_thread

    outside = await _outside(s)
    await _call(s, s.one)
    inside = (await _conversations(s))[s.one]["id"]
    for thread in (outside, inside):
        await _finish_a_turn(thread)
        await _checkpointed(thread)
    if ended is not _off_it:
        await _rows("DELETE FROM hook_outbox")
        await ended(s)
    before = await _left(inside)

    await delete_user_thread(s.chat_macro, CY, s.macro, shared=True)
    assert await _left(s.chat_macro, outside) == (0, 0, 0, 0)
    assert await _left(inside) == before
    # Told to nobody: the conversation was nobody's to read.
    assert told.events == [(outside, s.desk, "", ORG)]
    told.pruned.assert_called_once_with(s.desk)

    await delete_user_thread(s.one, CY, s.desk, shared=True)
    assert await _left(inside) == (0, 0, 0, 0)
    assert told.events[1:] == [(inside, s.desk, None, ORG)]


async def test_a_chat_is_not_deleted_while_a_bot_answers_in_it(s, told):  # noqa: F811
    from src.server.services.thread_delete import delete_user_thread
    from src.server.services.thread_mutation import MutationConflict
    from tests.integration.test_shared_thread_privacy_db import _start

    outside = await _outside(s)
    await _start(outside, CY)
    with pytest.raises(MutationConflict):
        await delete_user_thread(s.chat_macro, CY, s.macro, shared=True)
    assert (await _left(s.chat_macro, outside))[0] == 2 and told.events == []
    await _rows("UPDATE conversation_responses SET status = 'completed'")
    await delete_user_thread(s.chat_macro, CY, s.macro, shared=True)
    assert (await _left(s.chat_macro, outside))[0] == 0


async def test_a_call_claimed_as_its_chat_goes_ends_with_nothing_made(s, told):  # noqa: F811
    """Its job goes with the conversation, so its delivery is dropped, and a
    send already on its way makes no thread under the old id."""
    from src.server.database.runs.outbox import claim_outbox_jobs
    from src.server.handlers.chat.request_prep import make_thread
    from src.server.models.chat import ChatRequest, MentionReport
    from src.server.services.report_back.mention import mention_verdict
    from src.server.services.report_back.notify_turn import NotOwed
    from src.server.services.thread_delete import delete_user_thread

    outside = await _outside(s)
    (job,) = await claim_outbox_jobs(limit=5)
    owed = await mention_verdict(job)
    assert isinstance(owed.report, MentionReport)
    await delete_user_thread(s.chat_macro, CY, s.macro, shared=True)
    assert await _left(outside) == (0, 0, 0, 0)
    assert isinstance(await mention_verdict(job), NotOwed)
    request = ChatRequest(workspace_id=s.desk, messages=[], report_source=owed.report)
    assert await make_thread(request, outside, s.desk, CY) is False
    assert await _left(outside) == (0, 0, 0, 0)


async def test_a_call_waiting_on_the_chats_delete_is_refused(s, told):  # noqa: F811
    """A first call that lost to the delete leaves no conversation behind."""
    from src.server.database import pool, shared_bots
    from src.server.database.conversation import delete_thread

    async def deleting():
        async with pool.get_db_connection() as conn, conn.transaction():
            await conn.execute(
                "SELECT 1 FROM conversation_threads WHERE conversation_thread_id = %s FOR UPDATE",
                (s.chat_macro,),
            )
            assert await shared_bots.conversations_for(conn, s.chat_macro) == []
            await asyncio.sleep(0.5)
            await delete_thread(s.chat_macro, conn=conn)

    delete = asyncio.create_task(deleting())
    await asyncio.sleep(0.2)
    status, _ = await _status(_call(s, s.chat_macro))
    await delete
    assert status in (404, 409)
    assert await _conversations(s) == {}


# -- what became of a call --------------------------------------------------------------


async def _dispatched(post: str, status: str = "completed", opened_by: str | None = None) -> str:
    """The turn that takes the call ``post`` in, through the executor's own
    write; ``opened_by`` for one a live turn's step read instead."""
    from psycopg.types.json import Jsonb

    from src.server.database.runs.report_holds import confirm_steered_report_jobs
    from src.server.services.report_back.mention import _dispatched as took

    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id, conversation_thread_id::text AS thread FROM hook_outbox"
        " WHERE payload->>'post_id' = %s AND status = 'pending'", post,
    )
    run = str(uuid.uuid4())
    await _rows(
        "INSERT INTO conversation_responses (conversation_response_id, conversation_thread_id,"
        " turn_index, status, created_at, metadata) VALUES (%s, %s,"
        " (SELECT count(*) FROM conversation_responses WHERE conversation_thread_id = %s),"
        " 'in_progress', now(), %s)",
        run, job["thread"], job["thread"], Jsonb({"mention": {"post_id": opened_by or post}}),
    )
    if opened_by:
        await _rows(
            "UPDATE hook_outbox SET next_retry_at = 'infinity',"
            " payload = payload || jsonb_build_object('steered_run_id', %s::text)"
            " WHERE hook_outbox_id = %s", run, job["id"],
        )
        assert await confirm_steered_report_jobs([job["id"]], run_id=run) == [job["id"]]
    else:
        await took(job["id"], {"dispatched_run_id": run})
        await _rows("UPDATE hook_outbox SET status = 'done' WHERE hook_outbox_id = %s", job["id"])
    await _rows(
        "UPDATE conversation_responses SET status = %s WHERE conversation_response_id = %s", status, run
    )
    return run


async def _answered(s, chat: str, post: str, text: str) -> None:  # noqa: F811
    from src.server.services.thread_posts.service import write_bot_post
    from dataclasses import replace

    talk = (await _conversations(s))[chat]["id"]
    await write_bot_post(replace(await _group_bot(s, talk), answers=post), chat, text)


def _said(page) -> dict[str, tuple]:
    calls, _cursor = page
    return {
        c["post_id"]: (c["status"], [a["text"] for a in c["answers"]], c["conversation_id"])
        for c in calls
    }


async def test_a_dropped_call_never_reads_as_anothers_answer(s):  # noqa: F811
    """Cy's call runs and Bo's waits, Cy is answered and Bo's is dropped:
    the page reads the same once their jobs are purged."""
    from src.server.database.runs import outbox as outbox_db

    alice = await _call(s, s.one, "margins @desk", CY)
    bob = await _call(s, s.one, "capex @desk", BO)
    talk = (await _conversations(s))[s.one]["id"]
    assert _said(await _listed(s, CY)) == {alice: ("queued", [], None), bob: ("queued", [], None)}
    await _dispatched(alice)
    await _answered(s, s.one, alice, "Margins rose.")
    # Bo's job ends with no turn: its executor found nothing owed.
    (job,) = await outbox_db.claim_outbox_jobs(limit=5)
    assert job["payload"]["post_id"] == bob
    await outbox_db.ack_outbox_job(str(job["hook_outbox_id"]), attempts=job["attempts"])

    before = _said(await _listed(s, CY))
    assert before == {alice: ("answered", ["Margins rose."], talk), bob: ("dropped", [], None)}
    await _rows("DELETE FROM hook_outbox")
    assert _said(await _listed(s, CY)) == before


async def test_a_call_a_live_turn_took_in_shows_that_turns_answers(s):  # noqa: F811
    first = await _call(s, s.one, "margins @desk")
    joined = await _call(s, s.one, "and capex @desk")
    talk = (await _conversations(s))[s.one]["id"]
    await _dispatched(first)
    await _dispatched(joined, opened_by=first)
    await _answered(s, s.one, first, "Margins rose, capex fell.")

    before = _said(await _listed(s, CY))
    assert before == {p: ("answered", ["Margins rose, capex fell."], talk) for p in (first, joined)}
    await _rows("DELETE FROM hook_outbox")
    assert _said(await _listed(s, CY)) == before


async def test_a_call_delivered_again_waits_again_and_reads_by_its_new_turn(s):  # noqa: F811
    from src.server.database.thread_posts import call_again

    first = await _call(s, s.one, "margins @desk")
    left = await _call(s, s.one, "and capex @desk")
    await _dispatched(first)
    await _dispatched(left, opened_by=first)
    assert _said(await _listed(s, CY))[left][0] == "failed"
    assert await call_again(left, s.bot, s.one)
    assert _said(await _listed(s, CY))[left][0] == "queued"
    # The further delivery is made once, and a second ask changes nothing.
    await _dispatched(left, "in_progress")
    assert not await call_again(left, s.bot, s.one)
    assert _said(await _listed(s, CY))[left][0] == "running"


# -- the migration ----------------------------------------------------------------------


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
async def test_190_lets_a_post_under_way_finish(scratch, direction):  # noqa: F811
    """A post has written its chat's row and locks its bot next, as the
    migration starts: it waits for the post, which never waits for it."""
    import psycopg

    from tests.integration.test_117_legacy_annotations_to_layers_migration import _alembic

    start, end = ("189", "190") if direction == "upgrade" else ("190", "189")
    await _alembic(scratch, "upgrade", start)
    ws, thread, bot = (str(uuid.uuid4()) for _ in range(3))
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        await c.execute("INSERT INTO users (user_id) VALUES (%s)", (CY,))
        await c.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, 'w', 'running')",
            (ws, CY),
        )
        await c.execute(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status,"
            " thread_index) VALUES (%s, %s, 'completed', 0)", (thread, ws),
        )
        await c.execute(
            "INSERT INTO bots (bot_id, user_id, name, handle, description, reach, workspace_id)"
            " VALUES (%s, %s, 'Desk', 'desk', 'x', 'workspace', %s)", (bot, CY, ws),
        )
    async with await psycopg.AsyncConnection.connect(scratch) as post:
        await post.execute(
            "UPDATE conversation_threads SET updated_at = now() WHERE conversation_thread_id = %s",
            (thread,),
        )
        migrating = asyncio.create_task(_alembic(scratch, direction, end))
        await asyncio.sleep(2)
        assert not migrating.done()
        await asyncio.wait_for(
            post.execute("SELECT 1 FROM bots WHERE bot_id = %s FOR KEY SHARE", (bot,)), 3
        )
        await post.commit()
    await asyncio.wait_for(migrating, 60)
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        (version,) = await (await c.execute("SELECT version_num FROM alembic_version")).fetchone()
    assert version == end


# -- a restart while a turn answers -----------------------------------------------------


@pytest_asyncio.fixture
async def saver(s, test_db_pool, monkeypatch):  # noqa: F811
    """Nothing in a checkpoint waits on anyone."""
    from src.server.services.report_back import notify_turn

    monkeypatch.setattr(notify_turn, "_card_waits", AsyncMock(return_value=False))


async def _turn(thread: str, sender: str | None, *, metadata: dict | None = None, continues=None) -> str:
    """A run through the real START; ``continues`` the run it takes over, whose
    calls and stamp a resume takes as ``agent_run`` hands them to it."""
    from functools import partial

    from src.server.database.runs.hook_jobs import BOT_RUN_META
    from src.server.database.runs.lifecycle import QuerySpec, get_latest_attempt, start_run
    from src.server.database.thread_posts import take_over_calls
    from src.server.services.report_back import mention
    from src.server.services.report_back.handoff import carry

    run, hook = str(uuid.uuid4()), None
    (talk,) = await _rows(
        "SELECT bot_id::text AS bot FROM conversation_threads WHERE conversation_thread_id = %s", thread
    )
    if continues:
        prior = carry.PriorAttempt(latest=await get_latest_attempt(thread), retried=None)
        resume = SimpleNamespace(query_type="system", retry_of_run_id=None, hitl_response=None)
        assert carry.carried_run(resume, prior) == continues
        metadata = carry.carried_mention(resume, prior)
        hook = partial(
            take_over_calls, bot_id=talk["bot"], from_run=continues, run_id=run,
            answering=mention.answers(metadata),
        )
    await start_run(
        run_id=run, thread_id=thread, request_key=str(uuid.uuid4()), user_id=sender,
        metadata={
            **(metadata or {}), "user_id": sender,
            **({BOT_RUN_META: talk["bot"]} if talk["bot"] else {}),
        },
        query=QuerySpec(query_id=str(uuid.uuid4()), content="hi", query_type="system"),
        before_commit=hook,
    )
    return run


async def _ends(thread: str, run: str, status: str, **metadata) -> None:
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    done = await finalize_run(
        run_id=run, thread_id=thread, outcome=RunOutcome(status=status, metadata=metadata)
    )
    assert done.applied


async def _restarted(thread: str, run: str) -> None:
    """The drain's stop of a running turn, as its finalize records it."""
    await _ends(thread, run, "cancelled", cancelled_by_user=False, interrupted_by_restart=True)


async def _answering(  # noqa: F811
    s, chat: str, caller: str = CY, *, recorded: bool = True  # noqa: F811
) -> tuple[str, str, str]:
    """A call and the running turn that answers it: post, conversation, run;
    not yet ``recorded`` on the call, as when the process died in between."""
    from src.server.database.runs import outbox as outbox_db
    from src.server.services.report_back import mention

    post = await _call(s, chat, "margins @desk", caller)
    (job,) = [
        j for j in await outbox_db.claim_outbox_jobs(limit=5) if j["payload"]["post_id"] == post
    ]
    owed = await mention.mention_verdict(job)
    thread = str(job["conversation_thread_id"])
    run = await _turn(thread, caller, metadata=mention.run_metadata(owed.report))
    if recorded:
        await mention._dispatched(str(job["hook_outbox_id"]), {"dispatched_run_id": run})
    return post, thread, run


async def _resume_job(run: str) -> dict:
    (job,) = await _rows(
        "SELECT * FROM hook_outbox WHERE run_id = %s AND hook_type = 'restart_resume'", run
    )
    return {**job, "attempts": 1}


@pytest.fixture
def posted(monkeypatch):
    """The turns the outbox posts to the server itself."""
    from src.server.services.report_back import notify_turn

    post = AsyncMock(return_value=("dispatched", str(uuid.uuid4())))
    monkeypatch.setattr(notify_turn, "post_notification_turn", post)
    monkeypatch.setattr(notify_turn, "park_while_computer_away", AsyncMock(return_value=False))
    return post


@pytest.mark.parametrize("where", ["one", "chat_macro"], ids=["own_chat", "outside"])
async def test_a_call_cut_by_a_restart_is_answered_by_its_resume_as_its_caller(  # noqa: F811
    s, saver, posted, where  # noqa: F811
):
    """The conversation is its holder's, whom no credential may name. Until
    the resume ends the call reads as running, and what it posts at its end
    answers the same post."""
    from src.server.database.conversation.threads_read import get_thread_auth_meta
    from src.server.database.runs.lifecycle import get_latest_attempt
    from src.server.database.thread_post_calls import open_calls
    from src.server.services.agent_profiles import TurnBot
    from src.server.services.report_back.notify_turn import holds_notifications
    from src.server.services.report_back.restart import execute_restart_resume
    from src.server.utils.api import refuse_holder_credential

    chat = getattr(s, where)
    post, thread, cut = await _answering(s, chat)
    behind = await _call(s, chat, "capex @desk")
    await _restarted(thread, cut)
    assert _said(await _listed(s, CY))[post][0] == "running"
    assert {c["post_id"] for c in await open_calls(chat)} == {post, behind}
    # The call behind it waits for the resume.
    assert await holds_notifications(thread, await get_latest_attempt(thread))

    await execute_restart_resume(await _resume_job(cut))

    sent = posted.await_args.kwargs
    assert (sent["thread_id"], sent["user_id"], sent["route"]) == (thread, CY, "messages")
    refuse_holder_credential(sent["user_id"])
    assert await sent["still_due"]()
    bot = await TurnBot.of_thread(await get_thread_auth_meta(thread), user_id=DESK_HOLDER)
    assert bot.scope.saves_nothing is (where == "chat_macro")

    resumed = await _turn(thread, CY, continues=cut)
    assert _said(await _listed(s, CY))[post][0] == "running"
    await _ends(thread, resumed, "completed")
    (owed,) = await _rows(
        "SELECT payload FROM hook_outbox WHERE run_id = %s AND hook_type LIKE '%%fallback'", resumed
    )
    assert owed["payload"]["post_id"] == post
    await _answered(s, chat, post, "Margins rose.")
    assert _said(await _listed(s, CY))[post] == ("answered", ["Margins rose."], thread)


async def _out_of_the_desk(s) -> None:  # noqa: F811
    await _rows(
        "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s", s.desk, CY
    )


async def _outside_calls_off(s) -> None:  # noqa: F811
    await _rows("UPDATE shared_workspaces SET bot_outside_calls = FALSE WHERE workspace_id = %s", s.desk)


@pytest.mark.parametrize(
    "lost", [_out_of_the_desk, _outside_calls_off, _keep_in], ids=["member", "switch", "share_out"]
)
async def test_a_cut_call_no_longer_allowed_is_not_resumed(s, saver, posted, lost):  # noqa: F811
    from src.server.services.report_back.restart import execute_restart_resume

    post, thread, cut = await _answering(s, s.chat_macro)
    await _restarted(thread, cut)
    await lost(s)

    await execute_restart_resume(await _resume_job(cut))

    posted.assert_not_awaited()
    # An ordinary stop now: it holds nothing, and reads as failed.
    (run,) = await _rows(
        "SELECT metadata FROM conversation_responses WHERE conversation_response_id = %s", cut
    )
    assert "interrupted_by_restart" not in run["metadata"]
    await _rows(
        "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by)"
        " VALUES (%s, %s, 'member', %s) ON CONFLICT DO NOTHING", s.desk, CY, CY,
    )
    assert _said(await _listed(s, CY))[post][0] == "failed"


async def test_a_resume_the_callers_account_refuses_closes_the_call(s, saver, posted):  # noqa: F811
    """As its delivery's refusal does, so the chat's next caller is not held."""
    from src.server.database.thread_post_calls import refused_calls
    from src.server.services.report_back.restart import execute_restart_resume

    post, thread, cut = await _answering(s, s.one)
    await _restarted(thread, cut)

    async def refuse(**kwargs):
        await kwargs["on_refusal"]({"type": "credits", "message": "No credits left."})
        return "refused", None

    posted.side_effect = refuse
    await execute_restart_resume(await _resume_job(cut))

    (refused,) = await refused_calls(s.one, CY)
    assert (refused["post_id"], refused["refusal"]["type"]) == (post, "credits")
    assert _said(await _listed(s, CY))[post][0] == "failed"


async def test_an_ordinary_shared_thread_resumes_as_the_member_whose_turn_was_cut(s, saver, posted):  # noqa: F811
    from src.server.database.conversation import create_thread
    from src.server.services.report_back.notify_turn import NotOwed
    from src.server.services.report_back.restart import execute_restart_resume, resume_verdict

    thread = str(uuid.uuid4())
    await create_thread(conversation_thread_id=thread, workspace_id=s.desk, current_status="completed")
    await _rows("UPDATE conversation_threads SET workspace_shared_at = now() WHERE conversation_thread_id = %s", thread)
    await _ends(thread, await _turn(thread, CY), "completed")
    cut = await _turn(thread, BO)
    await _restarted(thread, cut)

    await execute_restart_resume(await _resume_job(cut))

    assert posted.await_args.kwargs["user_id"] == BO
    # A run that names nobody resumes as nobody, never as the holder.
    nobody = await _turn(thread, None)
    await _restarted(thread, nobody)
    assert isinstance(await resume_verdict(await _resume_job(nobody)), NotOwed)


async def _joins(s, run: str) -> str:  # noqa: F811
    """A further call of Cy's in the chat, read by the running turn ``run``."""
    from src.server.database.runs.report_holds import confirm_steered_report_jobs

    joined = await _call(s, s.one, "and capex @desk")
    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE payload->>'post_id' = %s", joined
    )
    await _rows(
        "UPDATE hook_outbox SET next_retry_at = 'infinity',"
        " payload = payload || jsonb_build_object('steered_run_id', %s::text)"
        " WHERE hook_outbox_id = %s", run, job["id"],
    )
    await confirm_steered_report_jobs([job["id"]], run_id=run)
    return joined


async def test_a_call_a_cut_turn_took_in_is_the_resumes_to_answer(s, saver):  # noqa: F811
    """Read mid-turn and left unanswered by the cut turn and its resume, it
    goes to the bot once more."""
    post, thread, cut = await _answering(s, s.one)
    joined = await _joins(s, cut)
    await _restarted(thread, cut)
    said = _said(await _listed(s, CY))
    assert (said[post][0], said[joined][0]) == ("running", "running")
    resumed = await _turn(thread, CY, continues=cut)
    await _ends(thread, resumed, "completed")
    assert _said(await _listed(s, CY))[joined][0] == "queued"


async def _parked_behind(s, thread: str) -> str:  # noqa: F811
    """Bo's call behind the cut turn, parked by its own executor."""
    from src.server.database.runs import outbox as outbox_db
    from src.server.services.report_back import mention

    await _rows("UPDATE hook_outbox SET status = 'done' WHERE conversation_thread_id = %s"
                " AND status = 'claimed'", thread)
    behind = await _call(s, s.one, "capex @desk", BO)
    (job,) = [
        j for j in await outbox_db.claim_outbox_jobs(limit=5) if j["payload"].get("post_id") == behind
    ]
    await mention._execute(job)
    assert await _due(behind) is False
    return behind


async def _due(post: str) -> bool:
    (job,) = await _rows(
        "SELECT status = 'pending' AND COALESCE(next_retry_at, now()) <= now() AS due"
        " FROM hook_outbox WHERE payload->>'post_id' = %s AND hook_type = 'bot_call'", post,
    )
    return job["due"]


async def _an_hour_later(run: str) -> None:
    """The restart that cut ``run`` past what a resume may come in. An ended
    run's stamps are frozen, so its guard is off for the one write."""
    from src.server.database import pool

    async with pool.get_db_connection() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        await conn.execute(
            "UPDATE conversation_responses SET cancel_requested_at = now() - interval '61 minutes'"
            " WHERE conversation_response_id = %s", (run,),
        )


async def _refusals(chat: str, who: str = CY) -> dict[str, str]:
    from src.server.database.thread_post_calls import refused_calls

    return {c["post_id"]: c["refusal"]["type"] for c in await refused_calls(chat, who)}


async def test_a_restart_during_the_resume_leaves_one_answer(s, saver, posted):  # noqa: F811
    from src.server.services.report_back.restart import execute_restart_resume

    post, thread, first = await _answering(s, s.one)
    await _restarted(thread, first)
    await execute_restart_resume(await _resume_job(first))
    second = await _turn(thread, CY, continues=first)
    await _restarted(thread, second)
    # The first resume's job, claimed again, finds the thread moved on.
    await execute_restart_resume(await _resume_job(first))
    assert await _refusals(s.one) == {}
    assert _said(await _listed(s, CY))[post][0] == "running"

    await execute_restart_resume(await _resume_job(second))
    assert (posted.await_count, posted.await_args.kwargs["user_id"]) == (2, CY)
    third = await _turn(thread, CY, continues=second)
    await _ends(thread, third, "completed")
    owed = await _rows(
        "SELECT run_id::text AS run FROM hook_outbox WHERE hook_type LIKE '%%fallback'"
        " AND payload->>'post_id' = %s", post,
    )
    assert owed == [{"run": third}]
    assert await _refusals(s.one) == {}


@pytest.mark.parametrize("joined", [False, True], ids=["alone", "joined"])
@pytest.mark.parametrize("ending", ["refused", "expired", "dead"])
async def test_a_resume_that_never_comes_settles_its_calls_and_lets_the_next_go(  # noqa: F811
    s, saver, posted, ending, joined, monkeypatch  # noqa: F811
):
    """Each call the cut turn took is refused once, to its caller alone, and
    the call parked behind it is due."""
    from src.server.database.runs.lifecycle import get_latest_attempt
    from src.server.services import hook_outbox
    from src.server.services.report_back import mention, restart
    from src.server.services.report_back.notify_turn import holds_notifications

    post, thread, cut = await _answering(s, s.one)
    taken = {post} | ({await _joins(s, cut)} if joined else set())
    await _restarted(thread, cut)
    behind = await _parked_behind(s, thread)
    said = {p: "interrupted" for p in taken}

    if ending == "refused":
        # The caller's Claude Code turns at once, which a delivery waits out.
        async def full(**kwargs):
            assert kwargs["room_refuses"] and not kwargs["room_fails_fast"]
            await kwargs["on_refusal"]({"type": "claude_code_off", "message": "At the limit."})
            return "refused", None

        posted.side_effect = full
        said[post] = "claude_code_off"
        await restart.execute_restart_resume(await _resume_job(cut))
    elif ending == "expired":
        await _an_hour_later(cut)
        await restart.execute_restart_resume(await _resume_job(cut))
        posted.assert_not_awaited()
    else:
        monkeypatch.setattr(mention, "still_owed", AsyncMock(side_effect=RuntimeError("no answer")))
        drainer = hook_outbox.HookOutboxDrainer()
        for attempt in range(1, hook_outbox.MAX_ATTEMPTS + 1):
            await _rows(
                "UPDATE hook_outbox SET status = 'claimed', attempts = %s"
                " WHERE run_id = %s AND hook_type = 'restart_resume'", attempt, cut,
            )
            await drainer._execute({**await _resume_job(cut), "attempts": attempt})
        assert (await _resume_job(cut))["status"] == "dead"
        for sweep in drainer._sweeps:
            if sweep.name == "dead resume":
                for _ in range(2):
                    for row in await sweep.run():
                        await sweep.on_row(row)

    assert await _refusals(s.one) == said
    assert await _refusals(s.one, BO) == {}
    assert not await holds_notifications(thread, await get_latest_attempt(thread))
    assert await _due(behind)
    # Settling twice changes nothing.
    await restart.settle_unowed(await _resume_job(cut))
    assert await _refusals(s.one) == said


async def test_a_call_answered_before_the_cut_is_not_refused_after(s, saver, posted):  # noqa: F811
    from src.server.services.report_back import restart

    post, thread, cut = await _answering(s, s.one)
    await _answered(s, s.one, post, "Margins rose.")
    await _restarted(thread, cut)

    async def refuse(**kwargs):
        await kwargs["on_refusal"]({"type": "credits", "message": "No credits left."})
        return "refused", None

    posted.side_effect = refuse
    await restart.execute_restart_resume(await _resume_job(cut))
    assert await _refusals(s.one) == {}
    assert _said(await _listed(s, CY))[post][0] == "answered"


async def test_a_dispatch_recorded_late_leaves_the_call_with_its_resume(s, saver, posted):  # noqa: F811
    """The process died between the turn's start and its record: the resume
    takes the call by its stamp, and the record written after it stays."""
    from src.server.database.runs import outbox as outbox_db
    from src.server.services.report_back import mention

    async def run_of(post: str) -> str:
        (call,) = await _rows("SELECT run_id::text AS run FROM thread_post_calls WHERE post_id = %s", post)
        return call["run"]

    post, thread, cut = await _answering(s, s.one, recorded=False)
    await _restarted(thread, cut)
    assert await run_of(post) is None
    resumed = await _turn(thread, CY, continues=cut)
    assert await run_of(post) == resumed
    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE payload->>'post_id' = %s"
        " AND hook_type = 'bot_call'", post,
    )
    await mention._dispatched(job["id"], {"dispatched_run_id": cut})
    assert await run_of(post) == resumed
    # Marked forward as before, and an unrecorded call of a resume that never
    # comes is refused by its stamp.
    await outbox_db.merge_job_payload(job["id"], {})
    await mention._dispatched(job["id"], {"dispatched_run_id": resumed})
    assert await run_of(post) == resumed


def _paused_after(monkeypatch, owner, name: str) -> tuple[asyncio.Event, asyncio.Event]:
    """``owner.name`` runs, then holds its transaction open until told: set
    once it has run, and the event that lets it go on."""
    real, ran, go_on = getattr(owner, name), asyncio.Event(), asyncio.Event()

    async def paused(*args, **kwargs):
        done = await real(*args, **kwargs)
        ran.set()
        await go_on.wait()
        return done

    monkeypatch.setattr(owner, name, paused)
    return ran, go_on


async def test_a_dispatch_recorded_as_the_resume_starts_leaves_the_call_with_it(  # noqa: F811
    s, saver, posted, monkeypatch, test_db_uri  # noqa: F811
):
    """The record waits out the START that took the call over, and then sees
    the run that START wrote."""
    import psycopg

    from src.server.database import thread_posts as posts_db
    from src.server.database.runs import outbox as outbox_db

    post, thread, cut = await _answering(s, s.one, recorded=False)
    await _restarted(thread, cut)
    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE payload->>'post_id' = %s"
        " AND hook_type = 'bot_call'", post,
    )
    ran, go_on = _paused_after(monkeypatch, posts_db, "take_over_calls")
    starting = asyncio.create_task(_turn(thread, CY, continues=cut))
    await asyncio.wait_for(ran.wait(), 5)
    # As mention._dispatched, on a session of its own.
    async with await psycopg.AsyncConnection.connect(test_db_uri) as conn:
        await outbox_db.merge_job_payload(job["id"], {"dispatched_run_id": cut}, conn=conn)
        recording = asyncio.create_task(posts_db.took_call(conn, job["id"]))
        await asyncio.sleep(0.5)
        assert not recording.done()
        go_on.set()
        resumed = await asyncio.wait_for(starting, 5)
        await asyncio.wait_for(recording, 5)
    (call,) = await _rows("SELECT run_id::text AS run FROM thread_post_calls WHERE post_id = %s", post)
    assert call["run"] == resumed


async def test_a_job_parking_as_a_resume_is_given_up_does_not_read_it_as_owed(  # noqa: F811
    s, saver, monkeypatch, test_db_uri  # noqa: F811
):
    """Released before it parked, it is let go by its own second read, which
    waits for the settle rather than read the stamp the settle drops."""
    from contextlib import asynccontextmanager

    import psycopg

    from src.server.contracts.status import is_restart_interrupted
    from src.server.database.runs import lifecycle, restart_resume
    from src.server.database.runs.lifecycle import get_latest_attempt

    _post, thread, cut = await _answering(s, s.one)
    await _restarted(thread, cut)
    assert is_restart_interrupted(await get_latest_attempt(thread))
    ran, go_on = _paused_after(monkeypatch, restart_resume, "release_deferred_notifications")
    settling = asyncio.create_task(restart_resume.settle_declined(thread, cut))
    await asyncio.wait_for(ran.wait(), 5)
    async with await psycopg.AsyncConnection.connect(test_db_uri) as conn:
        # The pool's one connection is the settle's.
        @asynccontextmanager
        async def own():
            yield conn

        monkeypatch.setattr(lifecycle, "pool", SimpleNamespace(get_db_connection=own))
        second_read = asyncio.create_task(get_latest_attempt(thread, wait_for_finalize=True))
        await asyncio.sleep(0.5)
        waited = not second_read.done()
        go_on.set()
        assert await asyncio.wait_for(settling, 5)
        assert not is_restart_interrupted(await asyncio.wait_for(second_read, 5))
    assert waited


async def test_an_unrecorded_call_is_refused_with_its_resume(s, saver):  # noqa: F811
    from src.server.services.report_back import restart

    post, thread, cut = await _answering(s, s.one, recorded=False)
    await _restarted(thread, cut)
    await restart.settle_unowed(await _resume_job(cut))
    assert await _refusals(s.one) == {post: "interrupted"}


async def test_a_later_turn_past_the_resume_takes_no_calls_over(s, saver):  # noqa: F811
    from src.server.database.runs.lifecycle import get_latest_attempt
    from src.server.services.report_back.handoff import carry

    _post, thread, cut = await _answering(s, s.one)
    await _restarted(thread, cut)
    await _an_hour_later(cut)
    prior = carry.PriorAttempt(latest=await get_latest_attempt(thread), retried=None)
    notice = SimpleNamespace(query_type="system", retry_of_run_id=None, hitl_response=None)
    assert (carry.carried_run(notice, prior), carry.carried_mention(notice, prior)) == (None, {})


@pytest.mark.parametrize("status", ["pending", "claimed", "done"])
@pytest.mark.parametrize("change", [_started_over, _moved], ids=["reset", "move"])
async def test_a_resume_still_to_come_keeps_the_bot_on_its_conversation(  # noqa: F811
    s, saver, change, status  # noqa: F811
):
    from src.server.database.shared_bots import BotBusy

    _post, thread, cut = await _answering(s, s.one)
    await _restarted(thread, cut)
    await _rows("UPDATE hook_outbox SET status = 'done' WHERE hook_type <> 'restart_resume'")
    await _rows("UPDATE hook_outbox SET status = %s WHERE hook_type = 'restart_resume'", status)
    if status == "done":
        await change(s)
        return
    with pytest.raises(BotBusy):
        await change(s)


async def _private_chat(s) -> str:  # noqa: F811
    from src.server.database.conversation import create_thread
    from src.server.database.conversation.threads_write import BotConversation

    thread = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread, workspace_id=s.desk, current_status="completed",
        created_by=CY, bot=BotConversation(s.bot, member_id=CY),
    )
    return thread


@pytest.mark.parametrize("lost", [False, True], ids=["still_its", "deleted"])
async def test_a_private_chat_resumes_only_as_the_bot_it_ran_as(s, saver, posted, lost):  # noqa: F811
    """Without the bot the turn would run past its limits."""
    from src.server.services.report_back.restart import execute_restart_resume

    thread = await _private_chat(s)
    cut = await _turn(thread, CY)
    await _restarted(thread, cut)
    if lost:
        await _deleted(s)
    await execute_restart_resume(await _resume_job(cut))
    assert posted.await_count == int(not lost)
    if not lost:
        return
    (run,) = await _rows(
        "SELECT metadata FROM conversation_responses WHERE conversation_response_id = %s", cut
    )
    assert "interrupted_by_restart" not in run["metadata"]


async def _stopped_task(thread: str, run: str, who: str, task: str) -> None:
    """A subagent ``who``'s turn launched, as the restart left it."""
    from harness.agent.wire import RESTART_STOP_ERROR_TYPE

    await _rows(
        "INSERT INTO subagent_tasks (thread_id, task_id, subagent_type) VALUES (%s, %s, 'research')",
        thread, task,
    )
    task_run = str(uuid.uuid4())
    await _rows(
        "INSERT INTO subagent_runs (task_run_id, thread_id, task_id, parent_run_id, user_id)"
        " VALUES (%s, %s, %s, %s, %s)", task_run, thread, task, run, who,
    )
    await _rows(
        "UPDATE subagent_runs SET status = 'cancelled', finalized_at = now(),"
        " failure = jsonb_build_object('error_type', %s::text) WHERE task_run_id = %s",
        RESTART_STOP_ERROR_TYPE, task_run,
    )
    await _rows(
        "UPDATE subagent_tasks SET latest_run_id = %s WHERE thread_id = %s AND task_id = %s",
        task_run, thread, task,
    )


@pytest.mark.parametrize("cut_too", [True, False], ids=["turn_cut", "subagents_alone"])
async def test_a_resume_offers_its_sender_only_the_subagents_they_launched(  # noqa: F811
    s, saver, posted, cut_too  # noqa: F811
):
    """Whoever resumes one pays for it. One whose launcher no longer reaches
    the thread is offered to nobody."""
    from src.server.database.conversation import create_thread
    from src.server.database.runs.restart_resume import enqueue_for_stopped_tasks
    from src.server.services.report_back.notify_turn import NotOwed
    from src.server.services.report_back.restart import resume_verdict

    thread = str(uuid.uuid4())
    await create_thread(conversation_thread_id=thread, workspace_id=s.desk, current_status="completed")
    await _rows("UPDATE conversation_threads SET workspace_shared_at = now() WHERE conversation_thread_id = %s", thread)
    earlier = await _turn(thread, CY)
    await _ends(thread, earlier, "completed")
    latest = await _turn(thread, BO)
    await _stopped_task(thread, earlier, CY, "cys")
    await _stopped_task(thread, latest, BO, "bos")
    if cut_too:
        await _restarted(thread, latest)
    else:
        await _ends(thread, latest, "completed")
        await enqueue_for_stopped_tasks(thread)

    async def offered():
        found = await resume_verdict(await _resume_job(latest))
        if isinstance(found, NotOwed):
            return None
        return found.user_id, [t.task_id for t in found.tasks]

    if cut_too:
        assert await offered() == (BO, ["bos"])
        return
    assert await offered() == (CY, ["cys"])
    await _out_of_the_desk(s)
    assert await offered() == (BO, ["bos"])
    await _rows("DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s", s.desk, BO)
    assert await offered() is None


# -- the feed against the outbox --------------------------------------------------------


async def test_a_join_committing_while_the_page_is_read_is_not_a_dropped_call(  # noqa: F811
    s, monkeypatch, test_db_uri  # noqa: F811
):
    import psycopg

    from src.server.database import workspace_bot_calls as calls

    _first, _thread, run = await _answering(s, s.one)
    joined = await _call(s, s.one, "and capex @desk")
    read = calls._work

    async def after_a_join(cur, bot_id, page):
        # On a connection of its own: the page holds the test pool's.
        async with await psycopg.AsyncConnection.connect(test_db_uri) as conn:
            await conn.execute(
                "UPDATE hook_outbox SET status = 'done' WHERE payload->>'post_id' = %s", (joined,)
            )
            await conn.execute(
                "UPDATE thread_post_calls SET run_id = %s WHERE post_id = %s", (run, joined)
            )
        return await read(cur, bot_id, page)

    monkeypatch.setattr(calls, "_work", after_a_join)
    assert _said(await _listed(s, CY))[joined][0] == "queued"
    monkeypatch.setattr(calls, "_work", read)
    assert _said(await _listed(s, CY))[joined][0] == "running"


async def test_a_dead_call_reads_as_dropped_only_once_nothing_brings_it_back(s):  # noqa: F811
    from src.server.database.runs.outbox_alerts import revive_dead_alerts

    post = await _call(s, s.one)

    async def dies(age: str) -> str:
        await _rows(
            "UPDATE hook_outbox SET status = 'dead', completed_at = now() - %s::interval"
            " WHERE payload->>'post_id' = %s", age, post,
        )
        return _said(await _listed(s, CY))[post][0]

    for _ in range(2):
        assert await dies("1 hour") == "queued"
        assert len(await revive_dead_alerts()) == 1
    # Brought back as often as it may be.
    assert await dies("1 hour") == "dropped"
    assert await revive_dead_alerts() == []
    await _rows("UPDATE hook_outbox SET payload = payload - 'revived'")
    assert await dies("2 days") == "dropped"


# -- a deleted workspace ----------------------------------------------------------------


async def test_a_deleted_workspaces_threads_are_no_threads(s, monkeypatch):  # noqa: F811
    """Its members' rows stay, which its own standing still reads."""
    from src.server.app.threads.crud import get_thread
    from src.server.services.shared_workspaces.access import standing

    outside = await _outside(s)
    assert (await get_thread(s.one, CY)).title == "Orchid one"
    assert (await _status(get_thread(outside, CY)))[0] == 200
    await _rows("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", s.desk)
    gone = await _status(get_thread(str(uuid.uuid4()), CY))
    assert await _status(get_thread(s.one, CY)) == gone == (404, "Thread not found")
    assert await _status(get_thread(outside, CY)) == gone
    assert (await get_thread(s.chat_macro, CY)).title == "Orchid macro"
    assert await standing(s.desk, CY) == "deleted"


# -- a chat's delete against a delivery -------------------------------------------------


async def test_a_chats_delete_waits_for_a_delivery_being_recorded(s, told, test_db_uri):  # noqa: F811
    """The delivery marks its job, then the call; the delete, come between,
    takes the job first too."""
    import psycopg

    from src.server.database import thread_posts as posts_db
    from src.server.database.runs import outbox as outbox_db
    from src.server.services.thread_delete import delete_user_thread

    post, thread, run = await _answering(s, s.one)
    # A turn over before its delivery was recorded, so nothing refuses the delete.
    await _ends(thread, run, "error")
    (job,) = await _rows(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE payload->>'post_id' = %s"
        " AND hook_type = 'bot_call'", post,
    )
    async with await psycopg.AsyncConnection.connect(test_db_uri) as conn:
        await outbox_db.merge_job_payload(job["id"], {"dispatched_run_id": run}, conn=conn)
        deleting = asyncio.create_task(delete_user_thread(s.one, CY, s.desk, shared=True))
        await asyncio.sleep(1)
        assert not deleting.done()
        await asyncio.wait_for(posts_db.took_call(conn, job["id"]), 5)
    await asyncio.wait_for(deleting, 10)
    assert await _rows("SELECT 1 FROM thread_post_calls") == []


@pytest.mark.parametrize("ran", ["all", "bots_left"])
async def test_190s_downgrade_runs_again_after_it_failed_past_the_threads_columns(scratch, ran):  # noqa: F811
    import psycopg

    from tests.integration.test_117_legacy_annotations_to_layers_migration import _alembic

    await _alembic(scratch, "upgrade", "190")
    await _alembic(scratch, "downgrade", "189")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        await c.execute("UPDATE alembic_version SET version_num = '190'")
        if ran == "bots_left":
            await c.execute("ALTER TABLE bots ADD COLUMN llm_model TEXT, ADD COLUMN created_by TEXT")
    await _alembic(scratch, "downgrade", "189")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        left = await (await c.execute(
            "SELECT count(*) FROM information_schema.columns WHERE column_name IN"
            " ('bot_member_id', 'bot_chat_id') OR (table_name = 'bots' AND column_name = 'llm_model')"
        )).fetchone()
        (old,) = await (await c.execute(
            "SELECT count(*) FROM pg_indexes WHERE indexname = 'uq_threads_bot_conversation'"
        )).fetchone()
    assert (left[0], old) == (0, 1)
    await _alembic(scratch, "upgrade", "190")
