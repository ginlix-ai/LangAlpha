"""A copy, and a move between two spaces, against real PostgreSQL: what
lands, what stays with the original, that both spaces commit together, and
that each space's counts still match its rows."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid

import pytest

from src.server.database.drive import copies, memos, reads, spaces, trash, writes
from src.server.database.drive.records import DriveError
from src.server.database.drive.writes import ContentRef
from tests.integration.drive_helpers import (
    LIMITS,
    agent_save,
    counts_of,
    mark,
    mark_from_link,
    marked_from_link,
    person_of,
    ref_of,
    save_text,
    space,  # noqa: F401
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.asyncio(loop_scope="session"),
    pytest.mark.usefixtures("patched_get_db_connection", "cleanup_tables"),
]


async def _team(name: str = "Research", org: str | None = None):
    return await spaces.team_space(org or f"org-{uuid.uuid4().hex[:12]}", f"t-{name}", name)


async def _copy(
    space, path, to, *, into=None, limits=LIMITS, into_limits=LIMITS, move=False, pooled=False,  # noqa: F811
    actor=None, **options,
):
    """``copies.copy``, or with ``move`` ``copies.move``, under the locks the
    service takes: one inside a space, both between two, the source's first."""
    into = into or space
    bounds = {space.space_id: limits}
    bounds.setdefault(into.space_id, into_limits)
    land = copies.move if move else copies.copy
    async with writes.locked_all(bounds, pooled=pooled) as txs:
        return await land(
            txs[space.space_id], txs[into.space_id], path, to, actor or person_of(space),
            owner=into.bytes_owner, **options,
        )


async def _put(where, path: str, text: str, by) -> None:
    """Save a short text in ``where``, a shared space, as the person ``by``."""
    ref, data = ref_of(text)
    async with writes.locked(where.space_id, LIMITS) as tx:
        await tx.save(path, ref, by, data=data)


async def _live(space, path):  # noqa: F811
    return await reads.live_entry(space.space_id, path=path)


async def _settled(db_conn, *spaces_) -> None:
    for each in spaces_:
        kept, counted = await counts_of(db_conn, each.space_id)
        assert kept == counted


async def test_a_copy_is_a_new_file_by_the_copier_with_the_heads_bytes(space, db_conn):  # noqa: F811
    await agent_save(space, "notes/a.md", "one")
    source = await agent_save(space, "notes/a.md", "two", sitting="later")
    carried = await _copy(space, "notes/a.md", "archive/a.md")
    copy = carried.entry
    assert (copy.path, copy.sha256, copy.head_seq) == ("archive/a.md", source.sha256, 1)
    assert copy.entry_id != source.entry_id and not isinstance(carried, copies.Moved)
    assert (copy.modified_by.kind, copy.modified_by.via) == ("person", "app")
    assert (await _live(space, "notes/a.md")).head_seq == source.head_seq
    await _settled(db_conn, space)


async def test_a_name_taken_refuses_a_copy_or_puts_it_beside(space):  # noqa: F811
    await save_text(space, "a.md", "one")
    with pytest.raises(DriveError) as refused:
        await _copy(space, "a.md", "a.md")
    assert refused.value.code == "exists"
    assert (await _copy(space, "a.md", "a.md", keep_both=True)).entry.path == "a (2).md"
    assert (await _copy(space, "a.md", "a.md", keep_both=True)).entry.path == "a (3).md"


async def test_a_folder_is_copied_with_everything_under_it_and_its_memos(space, db_conn):  # noqa: F811
    await save_text(space, "desk/q3.md", "memo")
    await save_text(space, "desk/data/prices.csv", "rows")
    await save_text(space, "desk/was.md", "former")
    await mark(space, "desk/q3.md", status="final", tickers=["AAPL"])
    await mark(space, "desk/was.md")
    await mark(space, "desk/was.md", memo=False)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.mkdir("desk/empty")
    carried = await _copy(space, "desk", "desk", keep_both=True)
    assert carried.entry.path == "desk (2)"
    under = {e.path: e for e in await reads.subtree(space.space_id, "desk (2)")}
    assert set(under) == {
        "desk (2)/q3.md",
        "desk (2)/data",
        "desk (2)/data/prices.csv",
        "desk (2)/was.md",
        "desk (2)/empty",
    }
    memo = under["desk (2)/q3.md"]
    assert memo.is_memo and (memo.memo.status, memo.memo.tickers) == ("final", ("AAPL",))
    assert memo.memo.final_seq == 1
    # A former memo's record stays with the original: the copy never was one.
    assert under["desk (2)/was.md"].memo is None
    record = await memos.record_page(memo.entry_id, before=None, limit=10)
    assert [type(item).__name__ for item in record.items] == ["MemoEvent", "RecordVersion"]
    await _settled(db_conn, space)


async def test_a_memo_revised_since_it_was_made_final_is_copied_as_a_draft(space):  # noqa: F811
    """Its head is not the text that was made final, which stays with the
    original: the copy is not final until someone makes it so."""
    team = await _team()
    await save_text(space, "kept.md", "final text")
    await save_text(space, "revised.md", "final text")
    for path in ("kept.md", "revised.md"):
        await mark(space, path, status="final")
    await save_text(space, "revised.md", "a later thought", sitting="later")
    revised = await _live(space, "revised.md")
    assert revised.memo.status == "final" and revised.memo.final_seq < revised.head_seq

    kept = (await _copy(space, "kept.md", "kept.md", into=team)).entry
    assert (kept.memo.status, kept.memo.final_seq) == ("final", 1)
    for move, to in ((False, "copied.md"), (True, "moved.md")):
        landed = (await _copy(space, "revised.md", to, into=team, move=move)).entry
        assert landed.is_memo and (landed.memo.status, landed.memo.final_seq) == ("draft", None)


async def test_a_move_is_a_trash_item_of_its_own(space):  # noqa: F811
    """Deleted just before by the same person in the same sitting: a second
    delete would join that item, and restoring the move's original would
    bring the other file back with it."""
    team, me = await _team(), person_of(space, "s1")
    for name in ("old.md", "a.md", "b.md"):
        await save_text(space, name, name)
    async with writes.locked(space.space_id, LIMITS) as tx:
        deleted = await trash.item_for(tx, me)
        await trash.end(tx, await tx.found("old.md"), me, deleted)
    first = await _copy(space, "a.md", "a.md", into=team, move=True, actor=me)
    second = await _copy(space, "b.md", "b.md", into=team, move=True, actor=me)
    assert len({deleted, first.trash_id, second.trash_id}) == 3
    async with writes.locked(space.space_id, LIMITS) as tx:
        back = await trash.restore(tx, first.trash_id)
    assert [e.path for e in back] == ["a.md"]


async def test_a_memo_moved_away_drops_the_note_that_would_take_it_back(space, db_conn):  # noqa: F811
    """A command renamed it aside, then it was moved to a team by name: a
    save to its first path later must not pull the original out of the trash."""
    team = await _team()
    await save_text(space, "q3.md.bak", "memo")
    await mark(space, "q3.md.bak")
    source = await _live(space, "q3.md.bak")
    await db_conn.execute(
        "UPDATE drive_memos SET aside_key = 'q3.md', aside_command = 'sed', aside_at = now()"
        " WHERE entry_id = %s",
        (source.entry_id,),
    )
    await db_conn.commit()
    await _copy(space, "q3.md.bak", "q3.md", into=team, move=True)
    cur = await db_conn.execute(
        "SELECT count(*) AS n FROM drive_memos WHERE entry_id = %s AND aside_key IS NOT NULL",
        (source.entry_id,),
    )
    assert next(iter(dict(await cur.fetchone()).values())) == 0


async def test_what_came_from_a_link_is_still_marked_wherever_it_goes(space):  # noqa: F811
    team = await _team()
    for path in ("page/a.html", "page/img/c.png", "own.md"):
        await save_text(space, path, path)
    await mark_from_link(space, "page")
    page = {"page", "page/a.html", "page/img", "page/img/c.png"}

    await _copy(space, "page", "copies/page")
    assert await marked_from_link(space) == page | {f"copies/{p}" for p in page}
    await _copy(space, "page/a.html", "in/a.html", into=team)
    await _copy(space, "own.md", "in/own.md", into=team)
    await _copy(space, "page", "in/page", into=team, move=True)
    assert await marked_from_link(team) == {"in/a.html", *(f"in/{p}" for p in page)}
    assert await marked_from_link(space) == {f"copies/{p}" for p in page}


async def test_a_file_saved_by_rename_keeps_the_mark_of_either(space):  # noqa: F811
    """A program saves by renaming its new bytes over the file: what they hold
    may still be the page from the link, whichever of the two was marked."""
    for path in ("theirs.html", "theirs.html.tmp", "copy.html", "mine.html", "mine.tmp"):
        await save_text(space, path, path)
    await mark_from_link(space, "theirs.html")
    await mark_from_link(space, "copy.html")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.rename("theirs.html.tmp", "theirs.html", person_of(space), replace=True)
        await tx.rename("copy.html", "mine.html", person_of(space), replace=True)
    assert await marked_from_link(space) == {"theirs.html", "mine.html"}
    await save_text(space, "plain.html", "plain")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.rename("mine.tmp", "plain.html", person_of(space), replace=True)
    assert "plain.html" not in await marked_from_link(space)


async def test_a_folder_is_not_copied_into_itself(space):  # noqa: F811
    await save_text(space, "desk/a.md", "one")
    with pytest.raises(DriveError) as refused:
        await _copy(space, "desk", "desk/inside/desk")
    assert refused.value.code == "invalid_path"


async def test_a_move_between_spaces_lands_as_it_was_saved_and_trashes_the_original(space, db_conn):  # noqa: F811
    team = await _team()
    await agent_save(space, "q3.md", "draft", thread="t-1", note="first pass")
    source = await agent_save(space, "q3.md", "final", sitting="s2", thread="t-1", note="the why")
    await mark(space, "q3.md", status="draft")
    carried = await _copy(space, "q3.md", "memos/q3.md", into=team, move=True)

    landed = await _live(team, "memos/q3.md")
    assert landed.entry_id == carried.entry.entry_id != source.entry_id
    assert (landed.sha256, landed.head_seq, landed.head_note) == (source.sha256, 1, "the why")
    # Who last saved it and when, not who moved it.
    assert (landed.modified_by.kind, landed.modified_by.agent) == ("agent", "main")
    assert landed.modified_by.thread_id == "t-1"
    assert landed.modified_at == source.modified_at
    assert landed.is_memo and landed.memo.status == "draft"

    assert await _live(space, "q3.md") is None
    [item] = await reads.trashed(space.space_id, None)
    assert item.trash_id == carried.trash_id and item.entry.entry_id == source.entry_id
    async with writes.locked(space.space_id, LIMITS) as tx:
        [back] = await trash.restore(tx, carried.trash_id)
    # The original comes back with every version it had.
    assert (back.path, back.head_seq, back.is_memo) == ("q3.md", source.head_seq, True)
    await _settled(db_conn, space, team)


async def test_a_folder_move_names_what_it_made_and_what_ended(space):  # noqa: F811
    """What a computer's mount shows the move from: every entry made, the
    top first, and each that ended in the source with the change it ended at."""
    team = await _team()
    for path in ("desk/a.md", "desk/sub/b.md"):
        await save_text(space, path, path)
    moved = await _copy(space, "desk", "in/desk", into=team, move=True)
    assert [e.path for e in moved.made] == [
        "in/desk", "in/desk/a.md", "in/desk/sub", "in/desk/sub/b.md",
    ]
    assert moved.entry.kind == "folder" and len({e.changed_seq for e in moved.made}) == 1
    async with writes.locked(space.space_id, LIMITS) as tx:
        ended = {e.entry_id: e for e in await tx.entries(moved.ended)}
    # A folder after what it held.
    assert [ended[i].path for i in moved.ended] == ["desk/sub/b.md", "desk/sub", "desk/a.md", "desk"]
    assert all(
        e.deleted_at is not None and e.changed_seq == moved.ended_seq for e in ended.values()
    )


async def test_a_move_refused_at_its_destination_leaves_both_spaces_as_they_were(space):  # noqa: F811
    team = await _team()
    await save_text(space, "a.md", "mine")
    await _put(team, "a.md", "theirs", person_of(space))
    with pytest.raises(DriveError) as refused:
        await _copy(space, "a.md", "a.md", into=team, move=True)
    assert refused.value.code == "exists"
    assert (await _live(space, "a.md")).sha256 == "sha-mine"
    assert (await _live(team, "a.md")).sha256 == "sha-theirs"
    assert await reads.trashed(space.space_id, None) == []


async def test_a_destination_with_no_room_refuses_the_move_whole(space):  # noqa: F811
    team = await _team()
    await save_text(space, "big.bin", "x" * 100)
    tight = dataclasses.replace(LIMITS, max_space_bytes=50, allowance_bytes=50)
    with pytest.raises(DriveError) as refused:
        await _copy(space, "big.bin", "big.bin", into=team, into_limits=tight, move=True)
    assert refused.value.code == "over_quota"
    assert await _live(space, "big.bin") is not None and await _live(team, "big.bin") is None
    few = dataclasses.replace(LIMITS, max_entries=1)
    with pytest.raises(DriveError) as refused:
        await _copy(space, "big.bin", "deep/big.bin", into=team, into_limits=few, move=True)
    assert refused.value.code == "too_many_entries"


async def test_what_a_move_frees_is_room_where_two_spaces_share_an_allowance(space):  # noqa: F811
    org, me = f"org-{uuid.uuid4().hex[:12]}", person_of(space)
    one, other = await _team("Alpha", org), await _team("Beta", org)
    await _put(one, "big.bin", "x" * 100, me)
    # The pool holds 100 of 120: the other space may keep 20 more.
    whole = dataclasses.replace(LIMITS, max_space_bytes=120, allowance_bytes=120)
    left = dataclasses.replace(whole, max_space_bytes=20)
    between = {"into": other, "limits": whole, "into_limits": left, "move": True, "actor": me}
    with pytest.raises(DriveError) as refused:
        await _copy(one, "big.bin", "big.bin", **between)
    assert refused.value.code == "over_quota"
    await _copy(one, "big.bin", "big.bin", pooled=True, **between)
    assert (await _live(other, "big.bin")).size == 100


async def test_a_pass_rolled_back_names_the_stores_bytes_and_writes_nothing(space):  # noqa: F811
    """What the service does while the destination's owner lacks bytes: the
    move runs, says which, and is rolled back once the commit's checks pass."""
    team, me = await _team(), person_of(space)
    ref = ContentRef("b" * 64, 9, False, "application/pdf")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.save("deck.pdf", ref, me, blob_user_id=space.bytes_owner)

    async def tried(into_limits=LIMITS):
        bounds = {space.space_id: LIMITS, team.space_id: into_limits}
        async with writes.locked_all(bounds) as txs:
            src, dst = txs[space.space_id], txs[team.space_id]
            seen.append(await copies.move(src, dst, "deck.pdf", "deck.pdf", me, owner=team.bytes_owner))
            dst.trial = True

    seen: list[copies.Moved] = []
    with pytest.raises(writes.Trial):
        await tried()
    assert seen[0].blobs == [copies.Blob(space.bytes_owner, "b" * 64, 9)]
    assert await _live(team, "deck.pdf") is None and await _live(space, "deck.pdf") is not None

    # The commit's own refusal comes first, so no byte is copied for a move
    # that has no room.
    tight = dataclasses.replace(LIMITS, max_space_bytes=5, allowance_bytes=5)
    with pytest.raises(DriveError) as refused:
        await tried(tight)
    assert refused.value.code == "over_quota"

    await _copy(space, "deck.pdf", "deck.pdf", into=team, move=True)
    found = await reads.content_of(team.space_id, (await _live(team, "deck.pdf")).entry_id, 1)
    assert found.blob_user_id == team.bytes_owner == f"drive-space-{team.space_id}"


async def test_bytes_the_destination_holds_already_need_no_copy_in_the_store(space):  # noqa: F811
    team = await _team()
    ref = ContentRef("c" * 64, 4, False, "application/pdf")
    for where in (space, team):
        async with writes.locked(where.space_id, LIMITS) as tx:
            await tx.save("deck.pdf", ref, person_of(space), blob_user_id=where.bytes_owner)
    carried = await _copy(space, "deck.pdf", "copy.pdf", into=team)
    assert carried.blobs == [] and carried.entry.sha256 == "c" * 64


async def test_moves_in_both_directions_at_once_both_land(space):  # noqa: F811
    team = await _team()
    for n in range(6):
        await save_text(space, f"out/{n}.md", f"out {n}")
        await _put(team, f"in/{n}.md", f"in {n}", person_of(space))
    await asyncio.wait_for(
        asyncio.gather(
            *(_copy(space, f"out/{n}.md", f"got/{n}.md", into=team, move=True) for n in range(6)),
            *(_copy(team, f"in/{n}.md", f"got/{n}.md", into=space, move=True,
                    actor=person_of(space)) for n in range(6)),
        ),
        timeout=30,
    )
    assert len(await reads.children(team.space_id, "got")) == 6
    assert len(await reads.children(space.space_id, "got")) == 6
