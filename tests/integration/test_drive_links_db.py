"""A Drive file's shared link against a real Postgres (migration 183): one per
file whoever makes it, owned by the file's space, closed with the file in the
trash and gone with a purge, and open to one team only beside the
organization's audience."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

import asyncio
import uuid

import psycopg
import pytest

from src.server.database import artifacts
from src.server.database.artifacts import (
    ArtifactNotFound,
    ReadBasis,
    SharingChanged,
    Shown,
    VersionFile,
    VersionMoved,
)
from src.server.database.artifacts.records import set_record
from src.server.database.drive import copies, reads, spaces, writes
from src.server.database.drive import trash as trash_rows
from src.server.database.drive.records import Actor
from src.server.database.share_links import get_link
from src.server.services.artifacts import drive_files, drive_links, following, snapshot
from src.server.utils import secret_redactor
from tests.integration.drive_helpers import (  # noqa: F401
    LIMITS,
    person_of,
    ref_of,
    save_text,
    space,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _publish(owner: str, link, **kw):
    body = b"# one"
    return await artifacts.publish_version(
        user_id=owner, artifact_id=link.artifact_id, read=ReadBasis.of(link), shown=Shown.of(link),
        files=[VersionFile(link.path, "0" * 64, len(body), "text/markdown", body)],
        title=None, label=None, keep_updated=kw.pop("keep_updated", None),
        loaded_files=[], left_out_files=[],
    )


async def _served(link, **kw):
    now = await artifacts.find_drive_link(artifact_id=link.artifact_id)
    return await artifacts.get_shared_version_file(
        code=link.code, artifact_id=link.artifact_id, revision=now.revision if now else 0,
        seq=now.shared_seq if now else 0, path="a.md", **kw,
    )


async def _shared(space, path="notes/a.md", **kw):
    entry = await save_text(space, path, "hello")
    link = await artifacts.ensure_drive_link(entry.entry_id, **{"audience": None, "team_id": None, **kw})
    await _publish(space.bytes_owner, link)
    return entry, await artifacts.find_drive_link(entry_id=entry.entry_id)


async def _team_space(user_id: str):
    return await spaces.team_space(f"org-{uuid.uuid4().hex[:8]}", "t-1", "Research")


async def test_a_file_has_one_link_however_many_ask_at_once(space):
    entry = await save_text(space, "notes/a.md", "hello")
    made = await asyncio.gather(
        *(artifacts.ensure_drive_link(entry.entry_id, audience=None, team_id=None) for _ in range(5))
    )
    assert len({a.artifact_id for a in made}) == 1
    link = made[0]
    assert (link.kind, link.workspace_id, link.path, link.shared) == ("drive_link", None, "notes/a.md", False)
    # A second ask later keeps what was chosen since.
    again = await artifacts.ensure_drive_link(entry.entry_id, audience="organization", team_id="t")
    assert (again.artifact_id, again.audience) == (link.artifact_id, None)


async def test_the_link_is_its_spaces_and_no_other_owner_changes_it(space):
    team = await _team_space(space.user_id)
    actor = Actor(kind="person", user_id=space.user_id, via="app", sitting=None)
    async with writes.locked(team.space_id, LIMITS) as tx:
        ref, data = ref_of("hello")
        entry = await tx.save("a.md", ref, actor, data=data)
    link = await artifacts.ensure_drive_link(entry.entry_id, audience="organization", team_id="t-1")
    # The person who made the file and the link is not its owner.
    with pytest.raises(ArtifactNotFound):
        await _publish(space.user_id, link)
    published = await _publish(team.bytes_owner, link)
    assert published.artifact.shared
    held = await _served(link, members=True)
    assert (held.owner_id, held.team_id) == (team.bytes_owner, "t-1")
    # A members' link is never answered as one open to anyone.
    assert await _served(link) is None


async def test_the_trash_closes_the_link_and_a_restore_opens_it(space):
    entry, link = await _shared(space)
    assert await _served(link) is not None
    async with writes.locked(space.space_id, LIMITS) as tx:
        trash_id = await trash_rows.trash(tx, "notes/a.md", person_of(space), None, False)
    assert await artifacts.find_drive_link(entry_id=entry.entry_id) is None
    assert (await get_link(link.code)).owner_id is None
    with pytest.raises(ArtifactNotFound):
        await artifacts.unshare(user_id=space.bytes_owner, artifact_id=link.artifact_id)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.restore(tx, trash_id)
    assert await _served(link) is not None


async def test_a_purge_takes_the_link_and_its_versions(space, db_conn):
    entry, link = await _shared(space)
    async with db_conn.cursor() as cur:
        await cur.execute("DELETE FROM drive_entries WHERE entry_id = %s", (entry.entry_id,))
        await cur.execute(
            "SELECT count(*) AS n FROM artifact_versions WHERE artifact_id = %s", (link.artifact_id,)
        )
        assert (await cur.fetchone())["n"] == 0
    assert await get_link(link.code) is None


async def test_a_rename_keeps_the_link_and_refuses_a_publish_read_before_it(space):
    entry, link = await _shared(space)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.move("notes/a.md", "later/b.md")
    moved = await artifacts.find_drive_link(entry_id=entry.entry_id)
    assert (moved.artifact_id, moved.path, moved.name) == (link.artifact_id, "later/b.md", "b.md")
    assert await _served(link) is not None
    with pytest.raises(VersionMoved):
        await _publish(space.bytes_owner, link)


async def test_a_space_lists_its_shared_live_files(space):
    entry, link = await _shared(space)
    private = await save_text(space, "notes/private.md", "p")
    await artifacts.ensure_drive_link(private.entry_id, audience=None, team_id=None)
    assert [a.entry_id for a in await artifacts.list_drive_links(space.space_id)] == [entry.entry_id]


async def test_a_team_is_kept_only_beside_the_organization(space, db_conn):
    _, link = await _shared(space)
    owner = {"user_id": space.bytes_owner, "artifact_id": link.artifact_id}
    team = await artifacts.set_audience(**owner, audience="organization", team_id="t-1")
    assert (team.audience, team.audience_team_id) == ("organization", "t-1")
    everyone = await artifacts.set_audience(**owner, audience=None, team_id=None)
    assert (everyone.audience, everyone.audience_team_id) == (None, None)
    with pytest.raises(psycopg.errors.CheckViolation):
        async with db_conn.cursor() as cur:
            await cur.execute(
                "UPDATE share_links SET audience_team_id = 't-1' WHERE artifact_id = %s",
                (link.artifact_id,),
            )


async def test_nothing_goes_out_by_a_link_that_stands_otherwise_than_it_was_shown(space):
    """Two people with one team's link: the one whose dialog is behind neither
    opens it to others nor opens it again after it was stopped."""
    _, link = await _shared(space)
    owner = {"user_id": space.bytes_owner, "artifact_id": link.artifact_id}
    shown = Shown.of(link)
    await artifacts.set_audience(**owner, audience="organization")
    with pytest.raises(SharingChanged):
        await artifacts.set_keep_updated(**owner, keep_updated=True, shown=shown)
    with pytest.raises(SharingChanged):
        await artifacts.set_audience(**owner, audience="organization", team_id="t-2", shown=shown)
    await artifacts.set_audience(**owner, audience=None)
    await artifacts.unshare(**owner)
    now = await artifacts.find_drive_link(artifact_id=link.artifact_id)
    with pytest.raises(SharingChanged):
        await artifacts.publish_version(
            **owner, read=ReadBasis.of(now), shown=shown, files=[], title=None, label=None,
            keep_updated=None, loaded_files=[], left_out_files=[],
        )
    assert not (await artifacts.find_drive_link(artifact_id=link.artifact_id)).shared
    # Turning it off is never refused.
    await artifacts.set_keep_updated(**owner, keep_updated=False)


# --- following the files a version was cut from ---

_PAGE = '<link href="../assets/app.css"><script>fetch("data.json")</script>{}'


async def _site(space, top="Site"):
    """A shared page kept updated, with a stylesheet and data beside it."""
    page = await save_text(space, f"{top}/pages/index.html", _PAGE.format("one"))
    await save_text(space, f"{top}/pages/data.json", '{"n": 1}')
    await save_text(space, f"{top}/assets/app.css", "a{}")
    link = await artifacts.ensure_drive_link(page.entry_id, audience=None, team_id=None)
    return page, (await _review(space, link, keep_updated=True)).artifact


async def _review(space, link, **kw):
    now = await snapshot.status(link, user_id=space.bytes_owner, loaded=(), actor=space.user_id)
    return await snapshot.publish(
        link, user_id=space.bytes_owner, actor=kw.pop("actor", space.user_id),
        reviewed=[e.path for e in now.snapshot.entries], label=None, loaded=(),
        **{"keep_updated": None, **kw},
    )


async def _move(space, path, to):
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.move(path, to)


async def _follow(space, page):
    """The link after a pass, and what its visitors get by path."""
    link = await artifacts.find_drive_link(entry_id=page.entry_id)
    await following.keep_one(link, space.bytes_owner)
    link = await artifacts.find_drive_link(entry_id=page.entry_id)
    return link, await artifacts.get_held_files(link.artifact_id, link.shared_seq)


async def test_a_link_follows_its_files_through_a_folder_renamed_inside_it(space):
    page, link = await _site(space)
    assert set(link.files) == {"Site/pages/index.html", "Site/pages/data.json", "Site/assets/app.css"}
    await _move(space, "Site/pages", "Site/views")
    await _move(space, "Site", "Archive/2026")
    await save_text(space, "Archive/2026/views/data.json", '{"n": 2}')
    after, files = await _follow(space, page)
    assert after.shared_seq == link.shared_seq + 1
    assert set(files) == {"views/index.html", "views/data.json", "assets/app.css"}
    assert set(after.files) == {f"Archive/2026/{p}" for p in files}


async def test_a_page_moved_alone_never_takes_its_new_folders_files(space):
    page, link = await _site(space)
    await save_text(space, "Other/pages/data.json", '{"private": true}')
    await save_text(space, "Other/assets/app.css", "b{}")
    before = await artifacts.get_held_files(link.artifact_id, link.shared_seq)
    await _move(space, "Site/pages/index.html", "Other/pages/index.html")
    after, files = await _follow(space, page)
    assert (after.latest_seq, files) == (link.latest_seq, before)
    # The owner's own review is what takes them.
    now = await _review(space, after)
    assert now.seq == link.shared_seq + 1


async def test_a_copy_is_read_whole_from_the_version_visitors_see(space):
    page, link = await _site(space)
    held = await artifacts.shared_version_files(link)
    assert {p: f.content for p, f in held.items()} == {
        "pages/index.html": _PAGE.format("one").encode(),
        "pages/data.json": b'{"n": 1}',
        "assets/app.css": b"a{}",
    }
    # Read before the next version, or before it was stopped: nothing, so no
    # copy mixes two versions or outlives the link.
    await save_text(space, "Site/pages/data.json", '{"n": 2}')
    after, _ = await _follow(space, page)
    assert await artifacts.shared_version_files(link) == {}
    assert (await artifacts.shared_version_files(after))["pages/data.json"].content == b'{"n": 2}'
    await artifacts.unshare(user_id=space.bytes_owner, artifact_id=link.artifact_id)
    assert await artifacts.shared_version_files(after) == {}


async def test_a_copy_reads_nothing_once_its_link_opens_to_others_or_its_file_is_gone(space):
    page, link = await _site(space)
    owner = {"user_id": space.bytes_owner, "artifact_id": link.artifact_id}
    narrowed = await artifacts.set_audience(**owner, audience="organization", team_id="t-1")
    assert await artifacts.shared_version_files(link) == {}
    assert await artifacts.shared_version_files(narrowed)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.trash(tx, page.path, person_of(space), None, False)
    assert await artifacts.shared_version_files(narrowed) == {}


async def _behind(space):
    return [a.artifact_id for a in await artifacts.list_drive_links(space.space_id, behind=True)]


async def test_the_sweep_refreshes_a_link_whose_own_pass_was_lost(space):
    page, link = await _site(space, "Work/Site")
    assert await _behind(space) == []
    await save_text(space, "Work/Site/pages/data.json", '{"n": 2}')
    assert space.space_id in await artifacts.spaces_behind()
    await drive_links.DriveLinkSweeper().sweep_once()
    after = await artifacts.find_drive_link(entry_id=page.entry_id)
    assert after.shared_seq == link.shared_seq + 1
    assert await _behind(space) == []
    version = await artifacts.get_version(after.artifact_id, after.shared_seq)
    assert (version.entry_path, version.folders_dropped) == ("pages/index.html", 2)


async def test_a_link_that_cannot_follow_is_looked_at_once_until_a_file_changes(space):
    page, link = await _site(space)
    async with writes.locked(space.space_id, LIMITS) as tx:
        gone = await trash_rows.trash(tx, "Site/pages/data.json", person_of(space), "file", False)
    assert await _behind(space) == [link.artifact_id]
    after, files = await _follow(space, page)
    assert (after.shared_seq, "pages/data.json" in files) == (link.shared_seq, True)
    assert await _behind(space) == []
    await save_text(space, "Site/assets/app.css", "b{}")
    assert await _behind(space) == [link.artifact_id]
    await _follow(space, page)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.restore(tx, gone)
    after, _ = await _follow(space, page)
    assert after.shared_seq == link.shared_seq + 1


async def test_a_page_moved_while_a_pass_reads_it_is_read_again(space):
    page, link = await _site(space)
    await save_text(space, "Site/pages/data.json", '{"n": 2}')
    [listed] = await artifacts.list_drive_links(space.space_id, behind=True)
    await _move(space, "Site", "Archive")
    await following.keep_one(listed, space.bytes_owner)
    assert await _behind(space) == [link.artifact_id]
    after, _ = await _follow(space, page)
    assert after.shared_seq == link.shared_seq + 1


async def test_a_file_left_out_stays_out_through_a_folder_rename(space):
    page = await save_text(space, "Deck/index.html", '<a href="appendix.html">more</a>')
    await save_text(space, "Deck/appendix.html", "private notes")
    link = await artifacts.ensure_drive_link(page.entry_id, audience=None, team_id=None)
    link = await artifacts.set_left_out(
        link, user_id=space.bytes_owner, path="Deck/appendix.html", left_out=True, cap=10
    )
    assert link.left_out_files == ("Deck/appendix.html",)
    link = (await _review(space, link)).artifact
    await _move(space, "Deck", "Slides")
    link = await artifacts.find_drive_link(entry_id=page.entry_id)
    assert link.left_out_files == ("Slides/appendix.html",)
    assert (await _review(space, link)).artifact.files == ("Slides/index.html",)


async def test_a_version_keeps_out_the_secrets_of_everyone_who_saved_its_files(space, monkeypatch):
    page, _ = await _site(space)
    mate = Actor(kind="agent", user_id="someone-else", via="tool", sitting=None)
    async with writes.locked(space.space_id, LIMITS) as tx:
        ref, data = ref_of('{"key": "their-own-secret"}')
        await tx.save("Site/pages/data.json", ref, mate, data=data)
    vaults = {"someone-else": {"API_KEY": "their-own-secret"}, space.user_id: {"API_KEY": "mine-instead"}}

    async def vault(user_id):
        return vaults.get(user_id, {})

    monkeypatch.setattr(secret_redactor, "get_vault_secrets_for_redaction", vault)
    link, _ = await _follow(space, page)
    held = await artifacts.get_shared_version_file(
        code=link.code, artifact_id=link.artifact_id, revision=link.revision,
        seq=link.shared_seq, path="pages/data.json",
    )
    assert b"their-own-secret" not in held.content and b"REDACTED" in held.content


async def test_a_file_remembers_who_saved_it_past_its_versions_and_its_copies(space):
    async def save(by, text, path="notes/a.md"):
        ref, data = ref_of(text)
        async with writes.locked(space.space_id, LIMITS) as tx:
            return await tx.save(path, ref, Actor(kind="person", user_id=by, via="app", sitting=None), data=data)

    for by, text in (("first", "1"), ("second", "2"), ("third", "3")):
        entry = await save(by, text)
    assert "first" not in {v.actor.user_id for v in (await reads.versions(entry.entry_id, LIMITS.history))[0]}
    everyone = {"first", "second", "third"}
    assert await reads.writers_of([entry.entry_id]) == everyone
    team, me = await _team_space(space.user_id), person_of(space)
    async with writes.locked_all({space.space_id: LIMITS, team.space_id: LIMITS}) as txs:
        await copies.move(
            txs[space.space_id], txs[team.space_id], "notes/a.md", "a.md", me, owner=team.bytes_owner
        )
    moved = await reads.live_entry(team.space_id, path="a.md")
    assert await reads.writers_of([moved.entry_id]) == everyone
    # Saved over another file by a rename, as an editor does.
    entry, over = await save("first", "4", "b.md"), await save("last", "5", "c.md")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.rename("b.md", "c.md", me, replace=True)
    assert await reads.writers_of([over.entry_id]) == {"first", "last", space.user_id}


async def test_a_link_keeps_out_the_secrets_of_whoever_saved_an_identical_file_put_over_its_own(space, monkeypatch):
    page, link = await _site(space)
    mate = Actor(kind="person", user_id="mate", via="app", sitting=None)
    ref, data = ref_of('{"n": 1}')
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.save("Site/pages/new.json", ref, mate, data=data)
        await tx.rename("Site/pages/new.json", "Site/pages/data.json", person_of(space), replace=True)

    async def vault(user_id):
        return {"API_KEY": '{"n": 1}'} if user_id == "mate" else {}

    monkeypatch.setattr(secret_redactor, "get_vault_secrets_for_redaction", vault)
    assert await _behind(space) == [link.artifact_id]
    after, _ = await _follow(space, page)
    held = await artifacts.get_shared_version_file(
        code=after.code, artifact_id=after.artifact_id, revision=after.revision,
        seq=after.shared_seq, path="pages/data.json",
    )
    assert after.shared_seq == link.shared_seq + 1 and b"REDACTED" in held.content


async def test_nothing_is_published_of_a_file_purged_while_it_is_read(space, monkeypatch):
    """Its bytes are read by then, and who saved them is gone."""
    page, link = await _site(space)
    read = snapshot._read_all

    async def then_purged(*args):
        contents = await read(*args)
        async with writes.locked(space.space_id, LIMITS) as tx:
            item = await trash_rows.trash(tx, "Site/pages/data.json", person_of(space), "file", False)
            await trash_rows.purge(tx, item, None)
        return contents

    monkeypatch.setattr(snapshot, "_read_all", then_purged)
    with pytest.raises(snapshot.SnapshotUnavailable):
        await _review(space, link)


async def test_a_publishers_secrets_stay_out_of_the_versions_after(space, monkeypatch):
    """The publisher never saved the file, and its savers are forgotten with
    its history: what a version kept out, the ones that follow it do too."""
    page = await save_text(space, "Site/pages/index.html", _PAGE.format("the-publishers-secret"))
    await save_text(space, "Site/pages/data.json", "{}")
    await save_text(space, "Site/assets/app.css", "a{}")
    vaults = {"publisher": {"API_KEY": "the-publishers-secret"}}

    async def vault(user_id):
        return vaults.get(user_id, {})

    monkeypatch.setattr(secret_redactor, "get_vault_secrets_for_redaction", vault)
    link = await artifacts.ensure_drive_link(page.entry_id, audience=None, team_id=None)
    link = (await _review(space, link, keep_updated=True, actor="publisher")).artifact
    assert set(link.secrets_of) == {"publisher", space.user_id}
    after, files = await _follow(space, page)
    assert after.shared_seq == link.shared_seq
    await save_text(space, "Site/pages/data.json", '{"n": 2}')
    after, files = await _follow(space, page)
    assert after.shared_seq == link.shared_seq + 1
    held = await artifacts.get_shared_version_file(
        code=link.code, artifact_id=link.artifact_id, revision=link.revision,
        seq=after.shared_seq, path="pages/index.html",
    )
    assert b"the-publishers-secret" not in held.content


async def test_a_page_may_name_its_files_in_another_case(space):
    """A Drive tells no case apart, so the page finds them, by both names."""
    page = await save_text(space, "Site/index.html", '<link rel="stylesheet" href="app.css">')
    await save_text(space, "Site/App.css", "a{}")
    link = await artifacts.ensure_drive_link(page.entry_id, audience=None, team_id=None)
    link = (await _review(space, link, keep_updated=True)).artifact
    await save_text(space, "Site/App.css", "b{}")
    after, files = await _follow(space, page)
    assert after.shared_seq == link.shared_seq + 1
    assert files["app.css"] == files["App.css"]


async def test_a_file_made_again_the_same_waits_for_an_update_and_then_is_followed(space, monkeypatch):
    page, link = await _site(space)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.trash(tx, "Site/pages/data.json", person_of(space), None, False)
    await save_text(space, "Site/pages/data.json", '{"n": 1}')
    # Told before any bytes are read, as every change in the space asks again.
    with monkeypatch.context() as unread:
        unread.setattr(drive_files.content_bytes, "read_range", None)
        after, _ = await _follow(space, page)
    assert after.shared_seq == link.shared_seq
    now = await snapshot.status(after, user_id=space.bytes_owner, loaded=(), actor=space.user_id)
    assert now.drift.changed == ["Site/pages/data.json"]
    updated = await _review(space, after)
    assert updated.cut
    await save_text(space, "Site/pages/data.json", '{"n": 2}')
    after, _ = await _follow(space, page)
    assert after.shared_seq == updated.seq + 1


async def test_only_the_links_a_change_touches_are_read_again(space):
    async def behind():
        return [a.entry_id for a in await artifacts.list_drive_links(space.space_id, behind=True)]

    one, _ = await _site(space, "One")
    two, _ = await _site(space, "Two")
    await save_text(space, "elsewhere.md", "nothing of theirs")
    assert await behind() == []
    await save_text(space, "One/assets/app.css", "b{}")
    assert await behind() == [one.entry_id]
    await _follow(space, one)
    assert await behind() == []
    # A folder moved, and a save of the same bytes, are looked at once.
    await _move(space, "Two", "Three")
    assert await behind() == [two.entry_id]
    await _follow(space, two)
    assert await behind() == []


async def test_one_link_that_fails_keeps_no_other_from_following(space, monkeypatch):
    one, first = await _site(space, "One")
    two, second = await _site(space, "Two")
    for top in ("One", "Two"):
        await save_text(space, f"{top}/pages/data.json", '{"n": 2}')

    async def at_once(*_):
        return True

    monkeypatch.setattr(following, "claim_change_pass", at_once)
    monkeypatch.setattr(following, "settle_change_pass", at_once)
    cut = following._cut_after_turn

    async def failing(artifact, user_id):
        if artifact.artifact_id == first.artifact_id:
            raise RuntimeError("unreadable")
        await cut(artifact, user_id)

    monkeypatch.setattr(following, "_cut_after_turn", failing)
    await drive_links._follow(space)
    after = await artifacts.find_drive_link(entry_id=two.entry_id)
    assert after.shared_seq == second.shared_seq + 1


async def test_a_slow_read_never_lands_over_a_newer_one_that_cut_nothing(space):
    """The file goes from A to B and back: the pass that read B finishes last."""
    page, link = await _site(space)
    slow = await _read_of(space, page, '{"n": 2}')
    await save_text(space, "Site/pages/data.json", '{"n": 1}')
    after, _ = await _follow(space, page)
    assert after.shared_seq == link.shared_seq
    with pytest.raises(VersionMoved):
        await _land(space, link, slow)


async def test_a_read_sealed_before_a_publishers_secrets_were_known_is_refused(space):
    page, link = await _site(space)
    slow = await _read_of(space, page, '{"n": 2}')
    # Someone else publishes the files as they were, which cuts nothing.
    await set_record(
        user_id=space.bytes_owner, artifact_id=link.artifact_id,
        assignments="secrets_of = array_append(l.secrets_of, 'publisher')", params={},
    )
    with pytest.raises(VersionMoved):
        await _land(space, link, slow)


async def _read_of(space, page, data):
    await save_text(space, "Site/pages/data.json", data)
    link = await artifacts.find_drive_link(entry_id=page.entry_id)
    return await snapshot.capture(
        link, user_id=space.bytes_owner, mode=snapshot.ReadMode.WARM_ONLY,
        source=snapshot.Listed(snapshot.frozen_list(link)),
    )


async def _land(space, link, read):
    await artifacts.turn_version(
        user_id=space.bytes_owner, artifact_id=link.artifact_id, read=ReadBasis.of(link),
        files=read.files, title=None, secrets_of=read.secrets_of,
    )


@pytest.mark.parametrize("sitting", [None, "one"])
async def test_every_spelling_of_a_file_is_read_at_the_head_first_found(space, sitting):
    """In one sitting too, where a save rewrites the version it was found at."""
    await save_text(space, "Site/App.css", "a{}", sitting=sitting)
    reader = drive_files.drive_reader(space.space_id)
    await reader.files.stat(["Site/App.css"])
    await save_text(space, "Site/App.css", "b{}", sitting=sitting)
    await reader.files.stat(["Site/app.css"])
    assert await reader.files.read("Site/app.css") == b"a{}"
    assert reader.entries["Site/App.css"] == reader.entries["Site/app.css"]
