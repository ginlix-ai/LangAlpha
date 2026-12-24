"""A message on a place in a file, and the files a call carries, against real
PostgreSQL.

The desk and its people are ``test_bot_seats_posts_db``'s. A spot is a
top-level message on a file of any post or comment of the chat, what follows
it are its comments, a message carrying a workspace file's copy opens one on
that copy, and the spot's fields come with the posts' own query. A call
carries its own files, its spot's, the quoted post's and its message's, each
once, with where the bot has a copy already.
"""

from __future__ import annotations

import uuid

import pytest

from tests.integration import test_bot_seats_posts_db as desk
from tests.integration.test_bot_seats_posts_db import LEE, MAYA, _seed
from tests.integration.test_group_chat_files_db import _count, _upload, _write

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_tuple_rows, accounts, feed = desk._tuple_rows, desk.accounts, desk.feed

ANCHOR = {"kind": "text", "quote": "capex up 12%", "label": "Guidance"}


def _new(name: str = "brief.html", data: bytes = b"<html></html>"):
    from src.server.database.thread_posts import NewFile

    return NewFile(str(uuid.uuid4()), name, "text/html", len(data), content=data)


async def _message_with_file(s, name: str = "deck.pdf"):
    upload = await _upload(LEE, name, b"%PDF deck")
    return (await _write(s, LEE, "the deck", [upload])).row, upload


async def test_a_spot_is_a_message_of_its_own_and_its_comments_follow_it(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import thread_posts as posts_db
    from src.server.database.thread_posts import SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    message, deck = await _message_with_file(s)
    root = (await _write(s, MAYA, "this number?", [], spot=SpotIn(file_id=deck, anchor=ANCHOR))).row
    assert root["parent_id"] is None
    assert (root["spot_root_id"], root["spot_opens"], root["spot_anchor"]) == (
        root["post_id"], True, ANCHOR,
    )
    assert (root["spot_file_id"], root["spot_file_name"], root["spot_on_post_id"]) == (
        deck, "deck.pdf", message["post_id"],
    )
    assert root["spot_on_parent_id"] is None
    reply = (await _write(s, LEE, "from the guide", [], parent_id=root["post_id"])).row
    # A comment names its spot and reads its place; only the opener is the one that opens it.
    assert (reply["spot_root_id"], reply["spot_opens"], reply["spot_anchor"]) == (
        root["post_id"], False, ANCHOR,
    )
    assert reply["spot_file_id"] == deck
    assert (root["spot_root_number"], reply["spot_root_number"]) == (2, 2)
    async with patched_get_db_connection() as conn:
        assert await _count(conn, "thread_posts WHERE anchor IS NOT NULL") == 1
    plain = (await _write(s, LEE, "unrelated", [], parent_id=message["post_id"])).row
    assert (plain["spot_root_id"], plain["spot_root_number"]) == (None, None)

    # A spot message is found by its id, like any top-level message; its comment is none.
    found = await posts_db.top_post(s.shared, root["post_id"])
    assert (found["post_id"], found["spot_root_number"]) == (root["post_id"], 2)
    assert await posts_db.top_post(s.shared, reply["post_id"]) is None
    comments, _ = await posts_db.page(s.shared, limit=10, parent=root["post_id"])
    assert [r["post_id"] for r in comments] == [reply["post_id"]]
    spots = await posts_db.spots_of_file(s.shared, deck)
    assert [r["post_id"] for r in spots] == [root["post_id"], reply["post_id"]]


async def test_a_spot_names_a_file_of_any_post_of_the_chat_and_no_other(
    patched_get_db_connection, cleanup_tables
):
    import psycopg

    from src.server.database.thread_posts import SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    message, deck = await _message_with_file(s)
    # A file on a comment, of another message, is one of the chat's too.
    on_comment = await _upload(MAYA, "q3.csv", b"1,2")
    commented = (await _write(s, MAYA, "numbers", [on_comment], parent_id=message["post_id"])).row
    assert commented["spot_root_id"] is None
    ok = (await _write(s, LEE, "this row", [], spot=SpotIn(file_id=on_comment, anchor=ANCHOR))).row
    assert (ok["spot_file_name"], ok["spot_on_post_id"], ok["spot_on_parent_id"]) == (
        "q3.csv", commented["post_id"], message["post_id"],
    )
    # A file of another chat of the workspace is not this chat's.
    elsewhere = await _upload(LEE, "model.xlsx", b"xls")
    await _write(s, LEE, "there", [elsewhere], chat=s.other)
    assert await _write(s, LEE, "x", [], spot=SpotIn(file_id=elsewhere, anchor=ANCHOR)) == (
        "spot_file_not_found"
    )
    assert await _write(s, LEE, "x", [], spot=SpotIn(file_id=str(uuid.uuid4()), anchor=ANCHOR)) == (
        "spot_file_not_found"
    )
    # The write is not asked to refuse a spot that is a comment: the table does.
    with pytest.raises(psycopg.errors.CheckViolation):
        await _write(s, LEE, "z", [], parent_id=message["post_id"],
                     spot=SpotIn(file_id=deck, anchor=ANCHOR))
    async with patched_get_db_connection() as conn:
        assert await _count(conn, "thread_posts WHERE thread_id = %s", s.shared) == 3


async def test_a_message_carrying_a_copy_opens_a_spot_its_comments_join(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import thread_post_files as files_db
    from src.server.database.thread_posts import SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    copy = _new()
    upload = await _upload(LEE, "extra.pdf")
    message = (await _write(s, LEE, "", [upload], new_files=[copy],
                            spot=SpotIn(file_id=copy.file_id, anchor=ANCHOR))).row
    # The copy goes first, the uploads after it.
    assert [f["name"] for f in message["files"]] == ["brief.html", "extra.pdf"]
    assert (message["spot_root_id"], message["spot_file_id"]) == (message["post_id"], copy.file_id)
    assert await files_db.file_content(copy.file_id) == b"<html></html>"
    # A range is read from Postgres without the rest; one past the end is empty.
    assert await files_db.file_content_range(copy.file_id, 1, 4) == b"html"
    assert await files_db.file_content_range(copy.file_id, 100, 4) == b""
    assert await files_db.file_content_range(str(uuid.uuid4()), 0, 4) is None
    comment = (await _write(s, MAYA, "why this chart?", [], parent_id=message["post_id"])).row
    assert (comment["spot_root_id"], comment["spot_opens"]) == (message["post_id"], False)
    assert comment["spot_file_id"] == copy.file_id
    # An upload on no post yet is no file of the chat.
    loose = await _upload(LEE, "loose.pdf")
    assert await _write(s, LEE, "no", [], spot=SpotIn(file_id=loose, anchor=ANCHOR)) == (
        "spot_file_not_found"
    )


async def test_an_anchor_past_its_cap_is_refused_by_the_write_and_by_the_table(
    patched_get_db_connection, cleanup_tables
):
    import psycopg

    from src.server.database.thread_posts import ANCHOR_MAX_BYTES, SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    message, deck = await _message_with_file(s)
    big = {"kind": "text", "quote": "é" * (ANCHOR_MAX_BYTES // 2)}
    assert await _write(s, LEE, "x", [], spot=SpotIn(file_id=deck, anchor=big)) == (
        "anchor_too_large"
    )
    async with patched_get_db_connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            await conn.execute(
                "UPDATE thread_posts SET anchor = jsonb_build_object('q', repeat('x', %s))"
                " WHERE post_id = %s",
                (ANCHOR_MAX_BYTES, message["post_id"]),
            )


async def test_bytes_postgres_holds_for_a_copy_count_toward_the_writers_cap(
    patched_get_db_connection, cleanup_tables
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _write(s, LEE, "", [await _upload(LEE, data=b"x" * 60)])
    copy = _new(data=b"y" * 50)
    assert await _write(s, LEE, "", [], new_files=[copy], max_held_bytes=100) == "held_bytes"
    assert not isinstance(await _write(s, LEE, "", [], new_files=[copy], max_held_bytes=200), str)


async def test_a_file_gone_leaves_its_spot_and_an_opener_gone_takes_its_comments(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import thread_posts as posts_db
    from src.server.database.thread_posts import SpotIn

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    _, deck = await _message_with_file(s)
    root = (await _write(s, MAYA, "?", [], spot=SpotIn(file_id=deck, anchor=ANCHOR))).row
    await _write(s, LEE, "!", [], parent_id=root["post_id"])
    async with patched_get_db_connection() as conn:
        await conn.execute("DELETE FROM thread_post_files WHERE file_id = %s", (deck,))
    kept = await posts_db.get_post(root["post_id"])
    assert (kept["spot_root_id"], kept["spot_file_id"], kept["spot_anchor"]) == (
        root["post_id"], None, ANCHOR,
    )
    async with patched_get_db_connection() as conn:
        await conn.execute("DELETE FROM thread_posts WHERE post_id = %s", (root["post_id"],))
        assert await _count(conn, "thread_posts WHERE parent_post_id = %s", root["post_id"]) == 0


async def test_a_call_carries_its_spots_its_quotes_and_its_messages_files_once(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import thread_post_files as files_db
    from src.server.database.thread_posts import NewFile, SpotIn
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    _, deck = await _message_with_file(s)
    root = (await _write(s, MAYA, "this?", [], spot=SpotIn(file_id=deck, anchor=ANCHOR))).row
    sheet = await _upload(MAYA, "q3.csv", b"1,2")
    quoted = (await _write(s, MAYA, "the numbers", [sheet], parent_id=root["post_id"])).row
    mine = NewFile(str(uuid.uuid4()), "model.xlsx", "application/octet-stream", 3,
                   content=b"xls", source_path="out/model.xlsx")
    # A bot posts only where it was called.
    await _write(s, MAYA, "@mira look", [], parent_id=root["post_id"], calls=s.mira)
    bots = (await _write(s, MAYA, "my model", [], parent_id=root["post_id"],
                         bot=s.mira, new_files=[mine])).row
    own = await _upload(MAYA, "note.txt", b"hi")
    call = (await _write(s, MAYA, "@mira check", [own], parent_id=root["post_id"],
                         calls=s.mira, quote_post_id=quoted["post_id"])).row

    rows = await files_db.carried_files(call["post_id"], s.mira)
    # Each with the number of the post it is on.
    assert [(r["name"], r["carried_from"], r["number"]) for r in rows] == [
        ("note.txt", "own", call["number"]), ("deck.pdf", "spot", 1),
        ("q3.csv", "quote", quoted["number"]),
    ]
    assert not any(r["bots_own"] for r in rows)
    await files_db.record_copies(s.mira, s.ws, [(deck, "work/uploads/deck_x.pdf")])
    again = {r["name"]: r for r in await files_db.carried_files(call["post_id"], s.mira)}
    assert (again["deck.pdf"]["copied_path"], again["deck.pdf"]["copied_workspace"]) == (
        "work/uploads/deck_x.pdf", s.ws,
    )
    # Another bot has no copy of it, and the bot's own post's file is its own.
    assert all(r["copied_path"] is None for r in await files_db.carried_files(call["post_id"], s.lex))
    quoting_mine = (await _write(s, MAYA, "@mira again", [], parent_id=root["post_id"],
                                 calls=s.mira, quote_post_id=bots["post_id"])).row
    (row,) = [r for r in await files_db.carried_files(quoting_mine["post_id"], s.mira)
              if r["name"] == "model.xlsx"]
    assert (row["bots_own"], row["source_path"]) == (True, "out/model.xlsx")


async def test_a_call_that_opens_a_spot_carries_its_file_as_the_spots(
    patched_get_db_connection, cleanup_tables, accounts, feed
):
    from src.server.database import thread_post_files as files_db
    from src.server.database.thread_posts import SpotIn
    from src.server.services.bots import seats

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await seats.seat_bot(MAYA, s.mira, s.ws)
    _, deck = await _message_with_file(s)
    call = (await _write(s, MAYA, "@mira this?", [], calls=s.mira,
                         spot=SpotIn(file_id=deck, anchor=ANCHOR))).row
    assert call["spot_opens"]
    rows = await files_db.carried_files(call["post_id"], s.mira)
    assert [(r["name"], r["carried_from"]) for r in rows] == [("deck.pdf", "spot")]
