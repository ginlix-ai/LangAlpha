"""The numbers of a bot's own chat (``bot_chat_messages``), against real
PostgreSQL: numbering, a post and its quote, and what an edit or a
regenerate takes out of the chat (``rewind``)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Optional

import pytest
import pytest_asyncio

from src.server.contracts.message_refs import QuotedMessage
from src.server.database import bot_chat_messages as chat
from src.server.database.bot_chat_messages import Message

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(autouse=True)
def _tuple_rows(patched_get_db_connection, monkeypatch):
    # Tuple rows, as the app's pool hands them, so a positional read shows.
    from tests.integration.test_steer_outbox_db import _app_rows

    _app_rows(monkeypatch)


async def _thread(conn, ws: uuid.UUID, user: str, index: int) -> str:
    thread = uuid.uuid4()
    async with conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
            " current_status, thread_index, title, created_by)"
            " VALUES (%s, %s, 'completed', %s, 'Bot chat', %s)",
            (thread, ws, index, user),
        )
    return str(thread)


@pytest_asyncio.fixture(loop_scope="session")
async def chats(patched_get_db_connection):
    """Two bot chats of one user."""
    from src.server.database import pool

    ws = uuid.uuid4()
    user = f"bcm-{ws}"
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("INSERT INTO users (user_id, name) VALUES (%s, 'Bcm')", (user,))
            await cur.execute(
                "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
                " VALUES (%s, %s, 'Bots', 'bots', 'running')",
                (ws, user),
            )
        return await _thread(conn, ws, user, 0), await _thread(conn, ws, user, 1)


def _opener(key: str, text: str = "q") -> Message:
    return Message(f"send:{key}", "opener", text)


def _steer(job: str, text: str = "s", request_key: Optional[str] = None) -> Message:
    """A steer read while the turn runs, keyed by its outbox row."""
    return Message(chat.steer_key(job), "steer", text, request_key)


def _ahead(job: str, text: str = "s", request_key: Optional[str] = None) -> Message:
    """A steer sent before the turn's input, which the turn reads ahead of it."""
    return Message(chat.steer_key(job), "ahead", text, request_key)


def _post(key: str, text: str = "p") -> Message:
    return Message(f"call:{key}", "post", text)


async def _one(thread: str, message: Message, turn: Optional[int]) -> int:
    (number,) = await chat.number_messages(thread, [message], turn)
    return number


async def _rows(thread: str) -> list[dict]:
    """Every row of the chat, gone ones too, in number order."""
    from src.server.database import pool

    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT number, kind, source_key, text, turn_index, request_key, gone"
            " FROM bot_chat_messages WHERE thread_id = %s ORDER BY number",
            (thread,),
        )
        names = ("number", "kind", "source_key", "text", "turn_index", "request_key", "gone")
        return [dict(zip(names, row)) for row in await cur.fetchall()]


async def _live(thread: str) -> dict[int, str]:
    return {r["number"]: r["source_key"] for r in await _rows(thread) if not r["gone"]}


async def _rewind(thread: str, from_turn: int, *, edit: bool) -> None:
    from src.server.database import pool

    async with pool.get_db_connection() as conn, conn.transaction():
        await chat.rewind(conn, thread, from_turn, edit=edit)


# -- numbering -----------------------------------------------------------------------


async def test_concurrent_writers_never_draw_one_number(chats):
    """Twenty racing messages get exactly 1..20."""
    one, _ = chats
    numbers = await asyncio.gather(*(_one(one, _steer(f"k{i}"), 0) for i in range(20)))
    assert sorted(numbers) == list(range(1, 21))
    assert len(await _rows(one)) == 20


async def test_racing_same_source_key_numbers_once(chats):
    """Ten concurrent calls with one key share one number and one row."""
    one, _ = chats
    numbers = await asyncio.gather(*(_one(one, _post("same"), 0) for _ in range(10)))
    assert set(numbers) == {1}
    assert len(await _rows(one)) == 1


async def test_a_batch_is_numbered_in_the_order_given(chats):
    one, _ = chats
    batch = [_steer("b"), _steer("a"), _opener("c")]
    assert await chat.number_messages(one, batch, 2) == [1, 2, 3]
    assert [r["source_key"] for r in await _rows(one)] == ["steer:b", "steer:a", "send:c"]
    assert await chat.number_messages(one, [], 2) == []


async def test_numbering_is_per_chat(chats):
    """Each chat starts at 1, and one key may recur in another chat."""
    one, two = chats
    assert await chat.number_messages(one, [_opener("a"), _opener("b")], 0) == [1, 2]
    assert await _one(two, _opener("a"), 0) == 1


async def test_a_steer_met_again_in_a_later_turn_keeps_its_number_and_takes_the_turn(chats):
    one, _ = chats
    assert await _one(one, _opener("q1"), 1) == 1
    assert await _one(one, _steer("s1", "and Intel", "rk-1"), 1) == 2
    # Taken but not read before the turn ended: the next turn reads it.
    assert await _one(one, _steer("s1", "changed", "rk-1"), 2) == 2
    (row,) = [r for r in await _rows(one) if r["number"] == 2]
    assert (row["kind"], row["turn_index"], row["request_key"], row["text"]) == (
        "steer", 2, "rk-1", "and Intel",
    )


async def test_a_steer_that_opens_its_own_turn_is_one_message(chats):
    """The same send arriving as a turn's opener turns the row into an
    opener the turn finds, and the app no longer holds it by its key."""
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    assert await _one(one, _steer("s1", request_key="rk-1"), 1) == 2
    assert await _one(one, Message(chat.steer_key("s1"), "opener", "s"), 2) == 2
    rows = await _rows(one)
    assert len(rows) == 2
    assert (rows[1]["kind"], rows[1]["turn_index"], rows[1]["request_key"]) == ("opener", 2, None)
    assert await chat.opener_number(one, 2) == 2


async def test_opener_number_is_the_turns_live_opener(chats):
    """A steer and a post open no turn; a turn with none has no opener."""
    one, two = chats
    await _one(one, _opener("q0"), 0)
    await chat.number_messages(one, [_steer("s1"), _opener("q1")], 1)
    await chat.post(one, _post("b1"), 1)
    assert await chat.opener_number(one, 0) == 1
    assert await chat.opener_number(one, 1) == 3
    await _one(one, _steer("s2"), 2)
    assert await chat.opener_number(one, 2) is None
    assert await chat.opener_number(one, 9) is None
    assert await chat.opener_number(two, 1) is None


async def test_text_is_cut_and_nul_stripped(chats):
    """A long text keeps TEXT_CHARS and a NUL byte never reaches the column."""
    one, _ = chats
    await chat.number_messages(
        one, [_opener("long", "a" * (chat.TEXT_CHARS + 500)), _steer("nul", "a\x00b")], 0
    )
    long, nul = await _rows(one)
    assert len(long["text"]) == chat.TEXT_CHARS
    assert nul["text"] == "ab"


async def test_deleting_the_thread_removes_its_messages(chats):
    """The rows follow their thread, and another chat's stay."""
    from src.server.database import pool

    one, two = chats
    await _one(one, _opener("a"), 0)
    await _one(two, _opener("a"), 0)
    async with pool.get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM conversation_threads WHERE conversation_thread_id = %s", (one,)
        )
    assert await _rows(one) == []
    assert len(await _rows(two)) == 1


# -- a post and its quote ------------------------------------------------------------


async def test_a_quote_of_the_message_right_above_is_dropped_and_an_older_one_kept(chats):
    one, _ = chats
    await _one(one, _opener("q1", "how did TSMC guide?"), 1)
    assert await chat.post(one, _post("p1", "Looking."), 1, quote=1) == (2, None)
    assert await chat.post(one, _post("p2", "Up 8%."), 1, quote=1) == (
        3, QuotedMessage(1, "user", "how did TSMC guide?", turn_index=1),
    )
    assert await chat.post(one, _post("p3"), 1, quote=2) == (
        4, QuotedMessage(2, "bot", "Looking.", turn_index=1),
    )


@pytest.mark.parametrize("read", [_ahead, _steer])
async def test_a_quoted_steer_carries_its_request_key(chats, read):
    one, _ = chats
    await chat.number_messages(one, [_opener("q1"), read("j-2", "and Intel", "rk-2")], 1)
    await chat.post(one, _post("p1"), 1)
    _, quoted = await chat.post(one, _post("p2"), 1, quote=2)
    assert quoted == QuotedMessage(2, "user", "and Intel", turn_index=1, request_key="rk-2")


@pytest.mark.parametrize("read", [_ahead, _steer])
async def test_a_quoted_steer_with_no_request_key_has_no_place_to_look(chats, read):
    """The app cannot tell it from the turn's other messages, so the quote
    names no turn for it."""
    one, _ = chats
    await chat.number_messages(one, [_opener("q1"), read("j-2", "and Intel")], 1)
    await chat.post(one, _post("p1"), 1)
    _, quoted = await chat.post(one, _post("p2"), 1, quote=2)
    assert quoted == QuotedMessage(2, "user", "and Intel")


async def test_a_post_run_again_answers_as_it_first_did(chats):
    """The post's own row exists the second time; what stood above it then
    is what stands above it now, whatever was written since."""
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    above = await chat.post(one, _post("p1"), 1, quote=1)
    older = await chat.post(one, _post("p2"), 1, quote=1)
    await chat.post(one, _post("p3"), 1)
    assert await chat.post(one, _post("p1"), 1, quote=1) == above == (2, None)
    assert await chat.post(one, _post("p2"), 1, quote=1) == older
    assert older[0] == 3 and older[1].number == 1
    assert len(await _rows(one)) == 4


@pytest.mark.parametrize("quote", [9, 0, -1, chat.NUMBER_MAX + 1])
async def test_a_quote_of_a_number_the_chat_lacks_writes_nothing(chats, quote):
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    assert await chat.post(one, _post("p1"), 1, quote=quote) == (None, None)
    assert len(await _rows(one)) == 1


async def test_a_quote_of_the_posts_own_or_a_later_number_writes_nothing(chats):
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    await chat.post(one, _post("p1"), 1)
    await chat.post(one, _post("p2"), 1)
    before = await _rows(one)
    # p1 is #2: neither itself nor #3, written after it, stands above it.
    assert await chat.post(one, _post("p1"), 1, quote=2) == (None, None)
    assert await chat.post(one, _post("p1"), 1, quote=3) == (None, None)
    # A post with no row yet cannot quote the number it would draw.
    assert await chat.post(one, _post("p9"), 1, quote=4) == (None, None)
    assert await _rows(one) == before


async def test_a_quote_of_a_gone_message_writes_nothing(chats):
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    await _one(one, _opener("q2"), 2)
    await _rewind(one, 2, edit=True)
    assert await chat.post(one, _post("p1"), 2, quote=2) == (None, None)
    assert await _live(one) == {1: "send:q1"}


async def test_a_gone_message_is_not_what_stands_above_a_post(chats):
    """The message above a post is the newest live one: a gone row between
    them does not make an older quote worth showing."""
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    await _one(one, _opener("q2"), 2)
    await _rewind(one, 2, edit=True)
    assert await chat.post(one, _post("p1"), 1, quote=1) == (3, None)


# -- an edit ---------------------------------------------------------------------


async def test_an_edit_takes_the_turn_out_and_numbers_its_new_message_afresh(chats):
    one, _ = chats
    await _one(one, _opener("q0"), 0)
    await chat.number_messages(one, [_steer("s1"), _opener("q1")], 1)
    await chat.post(one, _post("p1"), 1)
    await _one(one, _opener("q2"), 2)
    await _rewind(one, 1, edit=True)
    assert await _live(one) == {1: "send:q0"}
    assert await chat.opener_number(one, 1) is None
    # The edited message: a new number, higher than any given.
    assert await _one(one, _opener("q1-edited"), 1) == 6
    assert await chat.opener_number(one, 1) == 6
    # An old number is never quoted nor drawn again.
    assert await chat.post(one, _post("p2"), 1, quote=3) == (None, None)
    assert await chat.post(one, _post("p2"), 1) == (7, None)
    numbers = [r["number"] for r in await _rows(one)]
    assert numbers == sorted(set(numbers))


async def test_an_edit_frees_the_key_of_what_it_took_out(chats):
    """The same send met again after an edit is a new live row; its gone row
    keeps the old number."""
    one, _ = chats
    await _one(one, _opener("q1"), 1)
    await _rewind(one, 1, edit=True)
    assert await _one(one, _opener("q1"), 1) == 2
    rows = await _rows(one)
    assert [(r["number"], r["source_key"], r["gone"]) for r in rows] == [
        (1, "send:q1", True), (2, "send:q1", False),
    ]


async def test_a_rewind_leaves_other_chats_alone(chats):
    one, two = chats
    await _one(one, _opener("q1"), 1)
    await _one(two, _opener("q1"), 1)
    await _rewind(one, 1, edit=True)
    assert await _live(two) == {1: "send:q1"}


# -- a regenerate ----------------------------------------------------------------


async def test_a_regenerate_keeps_the_opener_and_what_was_read_ahead_of_it(chats):
    one, _ = chats
    await _one(one, _opener("q0"), 0)
    # Steers sent before turn 1's input are read ahead of its opener, those
    # sent while it ran as it runs.
    await chat.number_messages(one, [_ahead("j-ahead"), _opener("q1")], 1)
    await chat.post(one, _post("p1"), 1)
    await _one(one, _steer("j-during"), 1)
    await _one(one, _opener("q2"), 2)
    await chat.post(one, _post("p2"), 2)
    await _rewind(one, 1, edit=False)
    assert await _live(one) == {1: "send:q0", 2: "steer:j-ahead", 3: "send:q1"}
    assert await chat.opener_number(one, 1) == 3
    # The regenerated turn's posts draw past every number given.
    assert await chat.post(one, _post("p1-again"), 1, quote=1) == (
        8, QuotedMessage(1, "user", "q", turn_index=0),
    )


async def test_a_regenerate_keeps_what_was_read_ahead_when_the_opener_had_no_number(chats):
    """The opener's numbering failed: the steers read ahead of it are still
    in the turn's input checkpoint, so they stay."""
    one, _ = chats
    await chat.number_messages(one, [_ahead("j-1"), _ahead("j-2")], 1)
    await _one(one, _steer("j-3"), 1)
    await chat.post(one, _post("p1"), 1)
    await _rewind(one, 1, edit=False)
    assert await _live(one) == {1: "steer:j-1", 2: "steer:j-2"}
    assert await chat.opener_number(one, 1) is None


async def test_a_steer_read_as_the_turn_runs_after_a_failed_take_ahead_goes_on_a_regenerate(chats):
    """Numbered ahead, then (the take ahead failed) read by the turn's first
    model call instead: the row is a steer now, which a regenerate drops."""
    one, _ = chats
    await chat.number_messages(one, [_ahead("j-1"), _opener("q1")], 1)
    assert await _one(one, _steer("j-1"), 1) == 1
    assert [r["kind"] for r in await _rows(one)] == ["steer", "opener"]
    await _rewind(one, 1, edit=False)
    assert await _live(one) == {2: "send:q1"}


async def test_a_regenerate_of_a_turn_with_no_opener_takes_its_steers_out(chats):
    one, _ = chats
    await _one(one, _steer("s1"), 1)
    await chat.post(one, _post("p1"), 1)
    await _rewind(one, 1, edit=False)
    assert await _live(one) == {}


async def test_an_edit_takes_what_was_read_ahead_too(chats):
    one, _ = chats
    await chat.number_messages(one, [_ahead("j-1"), _opener("q1")], 1)
    await _rewind(one, 1, edit=True)
    assert await _live(one) == {}


@pytest.mark.parametrize("same_send", [True, False])
async def test_an_edit_back_then_a_regenerate_names_the_last_message(chats, same_send):
    """A, edited to B, edited back to A, then regenerated: the turn's id is
    the last A's, never B's."""
    one, _ = chats
    await _one(one, _opener("q0"), 0)
    first = await _one(one, _opener("a", "A"), 1)
    await _rewind(one, 1, edit=True)
    b = await _one(one, _opener("b", "B"), 1)
    await _rewind(one, 1, edit=True)
    last = await _one(one, _opener("a" if same_send else "a-again", "A"), 1)
    await _rewind(one, 1, edit=False)
    assert (first, b, last) == (2, 3, 4)
    assert await chat.opener_number(one, 1) == last
    assert await chat.post(one, _post("p"), 1, quote=b) == (None, None)
