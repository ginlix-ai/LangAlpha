"""Files on group chat messages and comments, against real PostgreSQL.

The desk and its people are ``test_bot_seats_posts_db``'s. A post takes
over its writer's ready, unsent uploads under row locks in its own
transaction, so a second post, a discard, a chat turn and the uploads'
sweeps each find either the upload or nothing, never a file the post
holds. A file opens for whoever reaches its chat, and a mention's turn
finds the files from the post itself.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest

from tests.integration import test_bot_seats_posts_db as desk
from tests.integration.test_bot_seats_posts_db import (
    HOLDER,
    LEE,
    MAYA,
    ORG,
    RAY,
    TEAM,
    TEO,
    _refusal,
    _seed,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_tuple_rows, accounts, feed = desk._tuple_rows, desk.accounts, desk.feed


async def _upload(user: str, name: str = "deck.pdf", data: bytes | None = b"%PDF-1.7 x",
                  key: bool = False) -> str:
    """A ready upload: its bytes in Postgres, or with ``key`` a store object."""
    from src.server.database import chat_attachments as db

    upload = str(uuid.uuid4())
    await db.create_attachment(
        attachment_id=upload, user_id=user, name=name, mime_type="application/pdf",
        size=len(data or b"0123"), mode="relay",
        object_key=f"attachments/{upload}/{name}" if key else None,
        store_upload_id=None, part_size=None, part_count=None, max_open=10,
    )
    await db.mark_ready(upload, content=None if key else data)
    return upload


async def _write(
    s, user: str, text: str, ids, chat: str | None = None, *,
    calls: str | None = None, bot: str | None = None, answers: str | None = None, **kw,
):
    """A post written straight through the rows: what ``write_post``
    returns, or its refusal's reason. A member's that ``calls`` a bot of
    theirs, or with ``bot`` that bot of ``user``'s writing it."""
    from src.server.contracts.group_chat import GroupBot
    from src.server.database import thread_posts as posts_db

    author = GroupBot(bot, user, answers=answers) if bot else posts_db.Member(user, (calls,) if calls else ())
    teams = (TEAM,) if user == TEO else ()
    try:
        return await posts_db.write_post(posts_db.NewPost(
            thread_id=chat or s.shared, workspace_id=s.ws, author=author,
            reach=posts_db.Reach(HOLDER, ORG, teams), text=text, attachment_ids=tuple(ids),
            new_files=tuple(kw.pop("new_files", ())), **kw,
        ))
    except posts_db.PostRefused as refused:
        return refused.reason


async def _one(conn, sql: str, *params):
    from psycopg.rows import tuple_row

    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(sql, params)
        return (await cur.fetchone())[0]


async def _count(conn, sql: str, *params) -> int:
    return await _one(conn, f"SELECT count(*) FROM {sql}", *params)


async def test_a_post_takes_its_uploads_in_order_and_they_leave_the_uploads(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import chat_attachments as att_db
    from src.server.database import thread_post_files as files_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    held = await _upload(LEE, "b.pdf", b"second")
    stored = await _upload(LEE, "a.pdf", key=True)

    written = await _write(s, LEE, "  ", [stored, held])

    assert not isinstance(written, str) and written.created
    post = written.row
    assert post["text"] == ""
    assert [(f["file_id"], f["name"]) for f in post["files"]] == [(stored, "a.pdf"), (held, "b.pdf")]
    # The upload rows are gone: nothing that reads uploads reaches them.
    assert await att_db.get_attachment(stored) is None and await att_db.get_attachment(held) is None
    files = [
        (await files_db.file_of_post(s.shared, post["post_id"], f))["file"] for f in (stored, held)
    ]
    assert [(f["object_key"], f["has_content"]) for f in files] == [
        (f"attachments/{stored}/a.pdf", False), (None, True),
    ]
    assert await files_db.file_content(held) == b"second"
    assert await files_db.file_content(stored) is None


_UPDATED = "SELECT updated_at FROM conversation_threads WHERE conversation_thread_id = %s"


async def test_a_post_refused_takes_nothing_and_moves_nothing(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import chat_attachments as att_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        before = await _one(conn, _UPDATED, s.shared)
    mine, teos = await _upload(LEE), await _upload(TEO)

    # Another person's upload, and one never made, refuse the whole post.
    assert await _write(s, LEE, "hi", [mine, teos]) == "attachment_unavailable"
    assert await _write(s, LEE, "hi", [mine, str(uuid.uuid4())]) == "attachment_unavailable"
    assert await _write(s, LEE, " ", []) == "empty"

    assert (await att_db.get_attachment(mine))["state"] == "ready"
    async with patched_get_db_connection() as conn:
        assert await _count(conn, "thread_posts") == 0
        assert await _count(conn, "thread_post_files") == 0
        # The refusal rolled back the chat's place in its list too.
        assert await _one(conn, _UPDATED, s.shared) == before


async def test_an_upload_a_turn_used_or_a_sweep_ended_is_no_ones_to_take(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import chat_attachments as att_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    sent, swept, discarded = await _upload(LEE), await _upload(LEE), await _upload(LEE)
    async with patched_get_db_connection() as conn:
        await att_db.mark_sent([sent], conn)
        await conn.execute(
            "UPDATE chat_attachments SET ready_at = now() - interval '1 day'"
            " WHERE attachment_id = %s",
            (swept,),
        )
    assert [r["attachment_id"] for r in await att_db.expire_unsent(timedelta(hours=1), 10, "x")] == [swept]
    await att_db.abort_unsent(discarded)

    for upload in (sent, swept, discarded):
        assert await _write(s, LEE, "hi", [upload]) == "attachment_unavailable"


async def _held_open(s, user: str, ids, chat: str):
    """A post holding its uploads, not yet committed, and the event that
    lets it commit: it waits where the writer's cursor moves, the last
    statement of its transaction."""
    from unittest.mock import patch

    from src.server.database import thread_posts as posts_db

    holding, go = asyncio.Event(), asyncio.Event()
    see_post = posts_db.see_post

    async def hold(*args):
        holding.set()
        await go.wait()
        return await see_post(*args)

    with patch.object(posts_db, "see_post", hold):
        task = asyncio.create_task(_write(s, user, "", ids, chat=chat))
        await asyncio.wait_for(holding.wait(), 5)
    return task, go


async def test_two_posts_naming_one_upload_give_it_to_one(
    patched_get_db_connection, cleanup_tables
):
    """Two chats, so the chat's own lock does not queue them: the upload's
    row lock does, and the second finds it taken."""
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    upload = await _upload(LEE)

    first, go = await _held_open(s, LEE, [upload], s.shared)
    second = asyncio.create_task(_write(s, LEE, "", [upload], chat=s.other))
    await asyncio.sleep(0.3)
    assert not second.done()
    go.set()

    assert (await first).created
    assert await second == "attachment_unavailable"
    async with patched_get_db_connection() as conn:
        assert await _count(conn, "thread_post_files") == 1
        assert await _count(conn, "thread_posts WHERE thread_id = %s", s.other) == 0


async def test_a_discard_or_a_turn_racing_a_post_finds_nothing(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import chat_attachments as att_db
    from src.server.database import thread_post_files as files_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    upload = await _upload(LEE, data=b"bytes")

    post, go = await _held_open(s, LEE, [upload], s.shared)
    discard = asyncio.create_task(att_db.abort_unsent(upload))

    async def turn():
        async with patched_get_db_connection() as conn, conn.transaction():
            return await att_db.mark_sent([upload], conn)

    sent = asyncio.create_task(turn())
    await asyncio.sleep(0.3)
    assert not discard.done() and not sent.done()
    go.set()

    written = await post
    assert await discard is None and await sent == set()
    assert await files_db.file_content(upload) == b"bytes"
    assert [f["file_id"] for f in written.row["files"]] == [upload]


async def test_the_uploads_sweeps_leave_a_posts_files_alone(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import chat_attachments as att_db
    from src.server.database import thread_post_files as files_db
    from src.server.database import thread_posts as posts_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    held, stored = await _upload(LEE, data=b"kept"), await _upload(LEE, key=True)
    post = (await _write(s, LEE, "", [held, stored])).row

    none = timedelta(0)
    assert await att_db.expire_uploads(10, "x") == []
    assert await att_db.expire_unsent(none, 10, "x") == []
    assert await att_db.claim_cleanups(timedelta(minutes=5), 10) == []
    assert await att_db.drop_sent_content(none, 10) == 0
    assert await att_db.prune_sent(none, 10) == 0
    assert await att_db.prune_aborted(none, 10) == 0

    assert [f["file_id"] for f in (await posts_db.get_post(post["post_id"]))["files"]] == [
        held, stored,
    ]
    assert await files_db.file_content(held) == b"kept"


async def test_a_retry_returns_the_first_post_with_its_files(
    patched_get_db_connection, cleanup_tables
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    upload = await _upload(LEE)

    first = await _write(s, LEE, "", [upload], request_key="k-1")
    # The upload is the post's now; the retry finds the post before looking.
    again = await _write(s, LEE, "", [upload], request_key="k-1")

    assert first.created and not again.created
    assert again.row["post_id"] == first.row["post_id"]
    assert [f["file_id"] for f in again.row["files"]] == [upload]


async def test_held_bytes_count_a_posts_files(patched_get_db_connection, cleanup_tables):
    from src.server.database import chat_attachments as att_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _write(s, LEE, "", [await _upload(LEE, data=b"x" * 60)])

    with pytest.raises(att_db.TooManyHeldBytes):
        await att_db.create_attachment(
            attachment_id=str(uuid.uuid4()), user_id=LEE, name="n", mime_type="text/plain",
            size=50, mode="relay", object_key=None, store_upload_id=None, part_size=None,
            part_count=None, max_open=10, max_held_bytes=100,
        )


async def test_a_file_opens_for_who_reaches_the_chat_and_only_from_its_post(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from fastapi import HTTPException

    from src.server.database import thread_post_files as files_db
    from src.server.services.thread_posts import files

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    upload = await _upload(LEE, data=b"pdf bytes")
    post = (await _write(s, LEE, "see", [upload])).row
    other = (await _write(s, LEE, "plain", [])).row
    elsewhere = (await _write(s, LEE, "there", [], chat=s.other)).row

    # Teo reaches the desk through his team.
    got = await files.file_bytes(TEO, s.shared, post["post_id"], upload)
    body = b"".join([c async for c in await files.stream(got, 0, got.size)])
    assert (got.name, body) == ("deck.pdf", b"pdf bytes")
    assert b"".join([c async for c in await files.stream(got, 4, 7)]) == b"byt"
    assert (await files.file_link(TEO, s.shared, post["post_id"], upload)).url is None

    # Ray is in the organization and does not reach the desk.
    status, _ = await _refusal(files.file_bytes(RAY, s.shared, post["post_id"], upload))
    assert status == 404
    # The file asked by another post of the chat, or the post by another chat.
    assert await files_db.file_of_post(s.shared, other["post_id"], upload) == {
        "post": True, "file": None,
    }
    assert await files_db.file_of_post(s.other, post["post_id"], upload) == {"post": False}
    for chat, post_id, code in (
        (s.shared, other["post_id"], "file_not_found"),
        (s.other, post["post_id"], "post_not_found"),
        (s.other, elsewhere["post_id"], "file_not_found"),
    ):
        with pytest.raises(HTTPException) as e:
            await files.file_bytes(MAYA, chat, post_id, upload)
        assert (e.value.status_code, e.value.detail["type"]) == (404, code)


async def test_a_mention_turn_finds_its_posts_files_while_the_bot_may_answer(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.models.chat import MentionReport
    from src.server.services.bots import seats
    from src.server.services.report_back import mention

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    upload = await _upload(MAYA, data=b"numbers")
    post = (await _write(s, MAYA, "", [upload], calls=s.mira)).row
    report = MentionReport(
        kind="mention", thread_id=s.shared, thread_handle="h", thread_title="t",
        workspace_id=s.ws, workspace_name="w", post_id=post["post_id"], number=post["number"],
        sender_name="Maya",
        text="", files=post["files"], place_files=post["files"],
    )

    own = str(uuid.uuid4())  # the bot's own workspace, which its turn runs in
    found = await mention.turn_files(report, MAYA, s.mira, own, own)
    (file,) = found.files
    assert file.source.post_id == post["post_id"] and await file.read() == b"numbers"
    # Another bot's turn, or a report naming another chat, reads nothing.
    assert not (await mention.turn_files(report, LEE, s.lex, own, own)).files
    moved = report.model_copy(update={"thread_id": s.other})
    assert [m.name for m in (await mention.turn_files(moved, MAYA, s.mira, own, own)).missing] == ["deck.pdf"]
    # A seat gone by the time of a retry: the files are named, not read.
    await seats.unseat_bot(MAYA, s.mira, s.ws)
    gone = await mention.turn_files(report, MAYA, s.mira, own, own)
    assert not gone.files and [m.name for m in gone.missing] == ["deck.pdf"]


async def test_a_messages_entry_names_its_own_files_its_spots_and_a_whole_quotes(
    patched_get_db_connection, cleanup_tables
):
    """``files_named``: a post's own files in order, then the file its spot
    is on and the files of a post it quotes whole, each once. A quote of
    some words, or a comment on a spot, names its own alone."""
    from src.server.database import thread_post_files as files_db
    from src.server.database.thread_posts import SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    first, second = await _upload(MAYA, "a.pdf"), await _upload(MAYA, "b.pdf")
    deck = (await _write(s, MAYA, "two decks", [first, second])).row
    anchor = {"kind": "text", "quote": "decks"}
    spot = (await _write(s, LEE, "this one", [await _upload(LEE, "c.pdf")],
                         spot=SpotIn(file_id=first, anchor=anchor))).row
    whole = (await _write(s, LEE, "both", [await _upload(LEE, "d.pdf")],
                          quote_post_id=deck["post_id"])).row
    words = (await _write(s, LEE, "these", [], quote_post_id=deck["post_id"],
                          quote_text="two")).row
    # On its spot's own file and quoting the deck whole: that file named once.
    both = (await _write(s, LEE, "again", [], quote_post_id=deck["post_id"],
                         spot=SpotIn(file_id=second, anchor=anchor))).row
    comment = (await _write(s, MAYA, "yes", [await _upload(MAYA, "e.pdf")],
                            parent_id=spot["post_id"])).row

    async def named(post) -> list[str]:
        return [f["name"] for f in await files_db.files_named(post["post_id"])]

    assert await named(deck) == ["a.pdf", "b.pdf"]
    assert await named(spot) == ["c.pdf", "a.pdf"]
    assert await named(whole) == ["d.pdf", "a.pdf", "b.pdf"]
    assert await named(words) == []
    assert await named(both) == ["a.pdf", "b.pdf"]
    assert await named(comment) == ["e.pdf"]
    assert await files_db.files_named(str(uuid.uuid4())) == []
    (row,) = await files_db.files_named(comment["post_id"])
    assert set(row) == {"file_id", "name", "mime_type", "size"}


async def test_a_file_is_found_by_its_id_with_its_chat(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import thread_post_files as files_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    held, stored = await _upload(LEE, "a.pdf", b"abc"), await _upload(LEE, "b.pdf", key=True)
    post = (await _write(s, LEE, "", [held], chat=s.other)).row
    other = (await _write(s, LEE, "", [stored])).row
    loose = await _upload(LEE, "loose.pdf")

    found = await files_db.file_in_chat(held)
    assert {k: found[k] for k in ("file_id", "post_id", "name", "size", "has_content",
                                   "object_key", "thread_id")} == {
        "file_id": held, "post_id": post["post_id"], "name": "a.pdf", "size": 3,
        "has_content": True, "object_key": None, "thread_id": s.other,
    }
    assert (await files_db.file_in_chat(stored))["thread_id"] == s.shared
    assert (await files_db.file_in_chat(stored))["post_id"] == other["post_id"]
    # An upload on no post, an unknown id, no id at all.
    for missing in (loose, str(uuid.uuid4()), "not-a-uuid"):
        assert await files_db.file_in_chat(missing) is None


async def test_the_chats_list_names_its_last_posts_files_and_a_chat_takes_them_when_it_goes(
    patched_get_db_connection, cleanup_tables
):
    from src.server.app.threads.items import thread_list_item
    from src.server.database.conversation.viewer_threads import group_chats_for_member

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    ids = [await _upload(LEE, f"f{n}.pdf") for n in range(4)]
    await _write(s, LEE, "", ids)

    rows, _ = await group_chats_for_member(s.ws, MAYA)
    (row,) = [r for r in rows if str(r["conversation_thread_id"]) == s.shared]
    last = thread_list_item(row).last_post
    assert (last.text, last.file_names, last.file_count) == ("", ["f0.pdf", "f1.pdf", "f2.pdf"], 4)

    async with patched_get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM conversation_threads WHERE conversation_thread_id = %s", (s.shared,)
        )
        assert await _count(conn, "thread_post_files") == 0


async def test_an_upload_that_lands_after_its_post_keeps_the_posts_file(
    patched_get_db_connection, cleanup_tables, monkeypatch
):
    """A second send of the same bytes, still going when the first was
    posted: the upload's row is gone because the message took it, and the
    object is the message's now."""
    from src.server.database import chat_attachments as att_db
    from src.server.services import chat_attachments as uploads

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    deleted = []
    monkeypatch.setattr(uploads, "delete_object", lambda key: deleted.append(key) or True)
    upload = await _upload(LEE, key=True)
    seen = {**await att_db.get_attachment(upload), "state": "uploading"}
    assert (await _write(s, LEE, "", [upload])).created

    assert (await uploads._settle_lost_race(seen, wrote_object=True))["state"] == "ready"
    assert deleted == []

    # One gone with no message behind it is cleaned up as before.
    gone = {**seen, "attachment_id": str(uuid.uuid4())}
    with pytest.raises(uploads.AttachmentEnded):
        await uploads._settle_lost_race(gone, wrote_object=True)
    assert deleted == [seen["object_key"]]
