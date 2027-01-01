"""Knowledge bases against real PostgreSQL (migration 167): the rows beside a
files space, a publish and its updates (new versions only where bytes
differ, new files, withdrawn ones), the record of each publish, the history
rule, unpublishing, and that neither the sweep nor the trash's bound takes
what an entry withdrew."""

from __future__ import annotations

import dataclasses
import json
import uuid

import psycopg
import pytest

from src.server.database.drive import (
    publications,
    publishing,
    reads,
    retention,
    spaces,
    trash,
    writes,
)
from src.server.database.drive.reads import fetch
from src.server.database.drive.records import DriveError, HistoryRule
from src.server.services.drive import knowledge, knowledge_reads, knowledge_takedown
from src.server.services.drive import service as drive
from tests.integration.drive_helpers import (
    LIMITS,
    counts_of,
    mark,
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


def _org() -> str:
    return f"org-{uuid.uuid4().hex[:12]}"


async def _kb(org: str | None = None):
    return await spaces.org_space(org or _org(), "Acme", purpose="knowledge")


async def _publish(source, kb, path, *, to=None, root=None, limits=LIMITS, title="T"):  # noqa: F811
    """``publishing.publish`` and its record under the locks the service takes."""
    actor = person_of(source)
    bounds = {source.space_id: LIMITS, kb.space_id: limits}
    async with writes.locked_all(bounds) as txs:
        published = await publishing.publish(
            txs[source.space_id], txs[kb.space_id], path, to or path.rsplit("/", 1)[-1],
            actor, owner=kb.bytes_owner, root_id=root,
        )
        row = await publications.record(
            txs[kb.space_id],
            root_entry_id=published.root.entry_id,
            title=title,
            summary="",
            publisher_id=actor.user_id,
            note=None,
            source={
                "source_kind": "drive",
                "source_space_id": source.space_id,
                "source_entry_id": published.source_id,
                "source_path": path,
            },
            produced=published.produced,
        )
    return published, row


async def _live(space, path):  # noqa: F811
    return await reads.live_entry(space.space_id, path=path)


async def _seqs(space, path, rule=LIMITS.history):  # noqa: F811
    entry = await _live(space, path)
    return [v.seq for v in (await reads.versions(entry.entry_id, rule))[0]]


# --- rows ----------------------------------------------------------------------------


async def test_a_knowledge_base_sits_beside_the_files_space():
    org = _org()
    files = await spaces.org_space(org, "Acme")
    kb = await spaces.org_space(org, "Acme", purpose="knowledge")
    again = await spaces.org_space(org, "Acme", purpose="knowledge")
    assert (files.folder, files.purpose) == ("org", "files")
    assert (kb.folder, kb.purpose, kb.writable) == ("kb-org", "knowledge", False)
    assert kb.space_id == again.space_id != files.space_id
    team = await spaces.team_space(org, "t1", "Research")
    team_kb = await spaces.team_space(org, "t1", "Research", purpose="knowledge")
    assert (team.folder, team_kb.folder) == ("team-research", "kb-team-research")
    listed = await spaces.team_spaces(org, ["t1"])
    assert [s.space_id for s in listed] == [team.space_id]
    listed = await spaces.team_spaces(org, ["t1"], purpose="knowledge")
    assert [s.space_id for s in listed] == [team_kb.space_id]
    assert await spaces.team_by_folder(org, "kb-team-research") == team_kb


async def test_the_table_refuses_a_knowledge_base_in_a_wrong_shape(seed_user):
    for sql, params in (
        (
            "INSERT INTO drive_spaces (kind, user_id, org_id, folder)"
            " VALUES ('kb_org', %(u)s, %(o)s, 'kb-org') RETURNING 1",
            {"u": seed_user["user_id"], "o": _org()},
        ),
        (
            "INSERT INTO drive_spaces (kind, org_id, folder)"
            " VALUES ('kb_org', %(o)s, 'org') RETURNING 1",
            {"o": _org()},
        ),
        (
            "INSERT INTO drive_spaces (kind, org_id, folder)"
            " VALUES ('org', %(o)s, 'kb-org') RETURNING 1",
            {"o": _org()},
        ),
        (
            "INSERT INTO drive_spaces (kind, org_id, team_id, folder)"
            " VALUES ('kb_team', %(o)s, 't', 'team-x') RETURNING 1",
            {"o": _org()},
        ),
        (
            "INSERT INTO drive_spaces (kind, org_id, folder)"
            " VALUES ('kb_team', %(o)s, 'kb-team-x') RETURNING 1",
            {"o": _org()},
        ),
    ):
        with pytest.raises(psycopg.errors.CheckViolation):
            await fetch(sql, params)


async def test_a_knowledge_base_is_unseen_by_a_query_for_files_spaces():
    """A build from before migration 167 asks for ``kind = 'org'`` and
    ``kind = 'team'`` rows and inserts against migration 163's indexes:
    with every kind of row in one organization it still finds only the
    files spaces, and its own inserts land or conflict as they did."""
    org = _org()
    kb = await spaces.org_space(org, "Acme", purpose="knowledge")
    team_kb = await spaces.team_space(org, "t1", "Research", purpose="knowledge")
    stored = await fetch(
        "SELECT kind FROM drive_spaces WHERE space_id = ANY(%(ids)s::uuid[]) ORDER BY kind",
        {"ids": [kb.space_id, team_kb.space_id]},
    )
    assert [r["kind"] for r in stored] == ["kb_org", "kb_team"]
    assert (kb.kind, team_kb.kind) == ("org", "team")
    old = {"org": org}
    assert await fetch(
        "SELECT 1 FROM drive_spaces WHERE kind = 'org' AND org_id = %(org)s", old
    ) == []
    assert await fetch(
        "SELECT 1 FROM drive_spaces WHERE kind = 'team' AND org_id = %(org)s"
        " AND team_id = 't1'", old
    ) == []
    # The old build's own inserts, as it wrote them, beside the knowledge bases.
    made = await fetch(
        "INSERT INTO drive_spaces (kind, org_id, name, named_at, folder)"
        " VALUES ('org', %(org)s, 'Acme', now(), 'org')"
        " ON CONFLICT (org_id) WHERE kind = 'org' DO NOTHING RETURNING space_id::text AS id",
        old,
    )
    again = await fetch(
        "INSERT INTO drive_spaces (kind, org_id, name, named_at, folder)"
        " VALUES ('org', %(org)s, 'Acme', now(), 'org')"
        " ON CONFLICT (org_id) WHERE kind = 'org' DO NOTHING RETURNING 1",
        old,
    )
    team = await fetch(
        "INSERT INTO drive_spaces (kind, org_id, team_id, name, named_at, folder)"
        " VALUES ('team', %(org)s, 't1', 'Research', now(), 'team-research')"
        " ON CONFLICT DO NOTHING RETURNING space_id::text AS id",
        old,
    )
    assert len(made) == 1 and again == [] and len(team) == 1
    assert (await spaces.org_space(org, "Acme")).space_id == made[0]["id"]
    assert (await spaces.team_space(org, "t1", "Research")).space_id == team[0]["id"]
    assert (await spaces.org_space(org, "Acme", purpose="knowledge")) == kb
    assert await spaces.team_by_folder(org, "team-research") == await spaces.team_space(
        org, "t1", "Research"
    )
    assert await spaces.team_by_folder(org, "kb-team-research") == team_kb
    # A second knowledge base for either is refused by its own index.
    for sql in (
        "INSERT INTO drive_spaces (kind, org_id, folder) VALUES ('kb_org', %(org)s, 'kb-org')",
        "INSERT INTO drive_spaces (kind, org_id, team_id, folder)"
        " VALUES ('kb_team', %(org)s, 't1', 'kb-team-other')",
        "INSERT INTO drive_spaces (kind, org_id, team_id, folder)"
        " VALUES ('kb_team', %(org)s, 't2', 'kb-team-research')",
    ):
        with pytest.raises(psycopg.errors.UniqueViolation):
            await fetch(sql + " RETURNING 1", old)
    assert len(await spaces.org_bytes(org)) == 4


# --- publishing ------------------------------------------------------------------------


async def test_a_first_publish_copies_and_records_what_it_made(space, db_conn):  # noqa: F811
    kb = await _kb()
    await save_text(space, "guide/a.md", "one")
    await save_text(space, "guide/sub/b.md", "two")
    published, row = await _publish(space, kb, "guide")
    assert published.root.path == "guide" and published.root.kind == "folder"
    a, b = await _live(kb, "guide/a.md"), await _live(kb, "guide/sub/b.md")
    assert published.produced == {a.entry_id: 1, b.entry_id: 1}
    assert (row["seq"], row["source_kind"], row["source_path"]) == (1, "drive", "guide")
    assert row["source_entry_id"] == (await _live(space, "guide")).entry_id
    assert row["produced"] == {a.entry_id: 1, b.entry_id: 1}
    # A name taken refuses a new entry.
    with pytest.raises(DriveError) as taken:
        await _publish(space, kb, "guide")
    assert taken.value.code == "exists"
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted


async def test_an_update_versions_what_changed_adds_what_is_new_and_withdraws_the_rest(
    space, db_conn  # noqa: F811
):
    kb = await _kb()
    await save_text(space, "guide/a.md", "one")
    await save_text(space, "guide/b.md", "bee")
    await save_text(space, "guide/old/c.md", "sea")
    first, _ = await _publish(space, kb, "guide")
    root = first.root.entry_id
    b_before = await _live(kb, "guide/b.md")

    await save_text(space, "guide/a.md", "one, revised")
    await save_text(space, "guide/new.md", "fresh")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "guide/old", person_of(space), None, False)

    second, row = await _publish(space, kb, "guide", root=root)
    a, b, new = [await _live(kb, p) for p in ("guide/a.md", "guide/b.md", "guide/new.md")]
    assert (a.head_seq, b.head_seq, new.head_seq) == (2, 1, 1)
    assert b == b_before  # the same bytes: no version, no change
    assert row["seq"] == 2 and row["produced"] == {
        a.entry_id: 2, b.entry_id: 1, new.entry_id: 1,
    }
    assert await _live(kb, "guide/old/c.md") is None and await _live(kb, "guide/old") is None
    withdrawn = await fetch(
        "SELECT path, ended, trash_id FROM drive_entries WHERE entry_id = ANY(%(ids)s::uuid[])"
        " ORDER BY path",
        {"ids": second.withdrawn},
    )
    assert [(r["path"], r["ended"], r["trash_id"]) for r in withdrawn] == [
        ("guide/old", "withdrawn", None),
        ("guide/old/c.md", "withdrawn", None),
    ]
    # Not in the trash, which lists only what can be restored.
    assert await reads.trashed(kb.space_id) == []
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted


async def test_publishing_an_unchanged_source_again_writes_no_version(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "a.md", "same")
    first, _ = await _publish(space, kb, "a.md")
    cursor = await reads.cursor(kb.space_id)
    again, row = await _publish(space, kb, "a.md", root=first.root.entry_id, title="Renamed")
    assert again.root.head_seq == 1 and again.root.changed_seq == first.root.changed_seq
    assert row["seq"] == 2 and row["produced"] == {first.root.entry_id: 1}
    # The record alone (a new title) still moves the entry in the change
    # feed, which the app's listing and an agent's mount read it again on.
    found = await reads.changes(kb.space_id, cursor)
    assert [e.entry_id for e in found.entries] == [first.root.entry_id]
    assert found.cursor == cursor + 1


async def test_a_memo_is_published_a_memo_and_its_mark_follows_the_source(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "memo.md", "draft one")
    await mark(space, "memo.md", status="draft", tickers=["AAPL"])
    first, _ = await _publish(space, kb, "memo.md")
    assert first.root.is_memo and first.root.memo.tickers == ("AAPL",)
    await save_text(space, "memo.md", "draft two")
    await mark(space, "memo.md", memo=False)
    again, _ = await _publish(space, kb, "memo.md", root=first.root.entry_id)
    assert again.root.head_seq == 2 and not again.root.is_memo


async def test_a_file_entry_is_not_updated_from_a_folder(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "a.md", "x")
    await save_text(space, "dir/b.md", "y")
    first, _ = await _publish(space, kb, "a.md")
    with pytest.raises(DriveError) as refused:
        await _publish(space, kb, "dir", root=first.root.entry_id)
    assert refused.value.code == "invalid"


async def test_every_small_version_is_kept_and_a_large_file_only_its_latest(space):  # noqa: F811
    kb = await _kb()
    small = dataclasses.replace(LIMITS, history=HistoryRule(max_bytes=20))
    await save_text(space, "s.md", "v1")
    await save_text(space, "big.md", "x" * 30)
    s, _ = await _publish(space, kb, "s.md", limits=small)
    big, _ = await _publish(space, kb, "big.md", limits=small)
    for n in (2, 3):
        await save_text(space, "s.md", f"v{n}")
        await save_text(space, "big.md", str(n) * 30)
        await _publish(space, kb, "s.md", root=s.root.entry_id, limits=small)
        await _publish(space, kb, "big.md", root=big.root.entry_id, limits=small)
    assert await _seqs(kb, "s.md", small.history) == [3, 2, 1]
    assert await _seqs(kb, "big.md", small.history) == [3]
    # The same rule in a files space keeps only an undo copy.
    for n in (1, 2, 3):
        await save_text(space, "plain.md", f"p{n}")
    assert len(await _seqs(space, "plain.md", small.history)) <= 2


async def test_neither_the_sweep_nor_the_trash_bound_takes_a_withdrawn_file(space, db_conn):  # noqa: F811
    kb = await _kb()
    await save_text(space, "g/a.md", "keep")
    await save_text(space, "g/b.md", "withdraw me")
    first, _ = await _publish(space, kb, "g")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "g/b.md", person_of(space), None, False)
    second, _ = await _publish(space, kb, "g", root=first.root.entry_id)
    (gone,) = second.withdrawn
    # Long past every day the sweep counts.
    await fetch(
        "UPDATE drive_entries SET deleted_at = now() - interval '400 days'"
        " WHERE entry_id = %(id)s RETURNING 1",
        {"id": gone},
    )
    tight = dataclasses.replace(LIMITS, max_trash_bytes=0)
    async with writes.upkeep(kb.space_id, tight) as tx:
        await trash.purge(tx, None, 14)
        await trash.bound(tx)
    left = await fetch(
        "SELECT ended FROM drive_entries WHERE entry_id = %(id)s", {"id": gone}
    )
    assert left == [{"ended": "withdrawn"}]
    versions = await fetch(
        "SELECT count(*) AS n FROM drive_versions WHERE entry_id = %(id)s", {"id": gone}
    )
    assert versions[0]["n"] == 1


async def test_unpublishing_trashes_the_entry_with_what_it_withdrew(space, db_conn):  # noqa: F811
    kb = await _kb()
    await save_text(space, "g/a.md", "a")
    await save_text(space, "g/b.md", "b")
    first, _ = await _publish(space, kb, "g")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "g/b.md", person_of(space), None, False)
    second, _ = await _publish(space, kb, "g", root=first.root.entry_id)
    trash_id = str(uuid.uuid4())
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await publishing.unpublish(tx, await tx.live(entry_id=first.root.entry_id), person_of(space), trash_id)
    assert await publications.entry(kb.space_id, root=first.root.entry_id) is None
    rows = await fetch(
        "SELECT ended, count(*) AS n FROM drive_entries WHERE space_id = %(s)s"
        " AND trash_id = %(t)s GROUP BY ended",
        {"s": kb.space_id, "t": trash_id},
    )
    assert rows == [{"ended": "trash", "n": 3}]
    assert [i.trash_id for i in await reads.trashed(kb.space_id)] == [trash_id]
    assert (await publications.live_entries(kb.space_id))[0] == []
    # The trash's days take it all, versions included.
    await fetch(
        "UPDATE drive_entries SET deleted_at = now() - interval '30 days'"
        " WHERE trash_id = %(t)s RETURNING 1",
        {"t": trash_id},
    )
    async with writes.upkeep(kb.space_id, LIMITS) as tx:
        assert await trash.purge(tx, None, 14) == 3
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted
    # The record stays.
    kept = await fetch(
        "SELECT k.unpublished_by, count(p.seq) AS n FROM kb_entries k"
        " JOIN kb_publications p ON p.root_entry_id = k.root_entry_id"
        " WHERE k.root_entry_id = %(r)s GROUP BY k.unpublished_by",
        {"r": first.root.entry_id},
    )
    assert kept == [{"unpublished_by": space.user_id, "n": 2}]


async def test_live_entries_are_newest_first_a_page_at_a_time(space):  # noqa: F811
    kb = await _kb()
    roots = []
    for name in ("a.md", "b.md", "c.md"):
        await save_text(space, name, name)
        roots.append((await _publish(space, kb, name, title=name))[0].root.entry_id)
    # An update moves an entry to the front.
    await save_text(space, "a.md", "a, again")
    await _publish(space, kb, "a.md", root=roots[0], title="a again")
    page, cursor = await publications.live_entries(kb.space_id, limit=2)
    assert [r["title"] for r in page] == ["a again", "c.md"]
    assert page[0]["seq"] == 2 and page[0]["first_publisher_id"] == space.user_id
    rest, end = await publications.live_entries(kb.space_id, limit=2, cursor=cursor)
    assert [r["title"] for r in rest] == ["b.md"] and end is None


async def test_an_entry_is_found_by_root_or_path_and_by_what_it_was_published_from(
    space,  # noqa: F811
):
    kb, other = await _kb(), await _kb()
    await save_text(space, "notes/a.md", "a")
    first, row = await _publish(space, kb, "notes/a.md", title="A")
    root = first.root.entry_id
    await save_text(space, "notes/a.md", "a2")
    await _publish(space, kb, "notes/a.md", root=root, title="A2")
    found = await publications.entry(kb.space_id, root=root)
    assert (found["title"], found["seq"], found["path"], found["kind"]) == ("A2", 2, "a.md", "file")
    assert found["first_publisher_id"] == space.user_id and found["org_id"] == kb.org_id
    assert await publications.entry(kb.space_id, path="A.MD") == found
    assert await publications.entry(None, root=root) == found
    assert await publications.entry(other.space_id, root=root) is None
    assert [v["title"] for v in await publications.versions(kb.space_id, root)] == ["A", "A2"]
    assert await publications.versions(kb.space_id, path="A.MD") == await publications.versions(
        kb.space_id, root
    )
    assert await publications.versions(other.space_id, path="a.md") == []
    source = {"source_space_id": space.space_id, "source_entry_id": row["source_entry_id"]}
    published = await publications.published_as([kb.space_id, other.space_id], **source)
    assert [(p["space_id"], p["root_entry_id"]) for p in published] == [(kb.space_id, root)]
    assert await publications.published_as([other.space_id], **source) == []
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await publishing.unpublish(tx, await tx.live(entry_id=root), person_of(space), str(uuid.uuid4()))
    assert await publications.published_as([kb.space_id], **source) == []
    assert await publications.versions(kb.space_id, root) == []


async def test_a_thread_is_found_published_as_its_last_publish_only(space):  # noqa: F811
    kb, actor = await _kb(), person_of(space)
    t1, t2, source = (str(uuid.uuid4()) for _ in range(3))
    moved = await _publish_thread(kb, actor, t1, "one")
    await _publish_thread(kb, actor, t2, "one again", root=moved)
    forked = await _publish_thread(kb, actor, t2, "two", borrowed=[source])

    def roots(rows):
        return sorted(r["root_entry_id"] for r in rows)

    assert await publications.published_as([kb.space_id], thread_id=t1) == []
    assert roots(await publications.published_as([kb.space_id], thread_id=t2)) == sorted(
        [moved, forked]
    )
    assert await publications.published_as([kb.space_id], thread_id=source) == []


async def test_the_source_is_told_changed_when_it_differs(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "g/a.md", "a")
    first, row = await _publish(space, kb, "g")
    differs = (kb.space_id, first.root.entry_id, space.space_id, row["source_entry_id"])
    assert await publications.source_differs(*differs) is False
    await save_text(space, "g/a.md", "a2")
    assert await publications.source_differs(*differs) is True
    await _publish(space, kb, "g", root=first.root.entry_id)
    assert await publications.source_differs(*differs) is False
    await save_text(space, "g/new.md", "n")
    assert await publications.source_differs(*differs) is True
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "g", person_of(space), None, False)
    assert await publications.source_differs(*differs) is None


# --- the service ---------------------------------------------------------------------


async def test_the_service_publishes_through_one_handle_and_refuses_every_other_change(
    space, seed_workspace, monkeypatch  # noqa: F811
):
    monkeypatch.setattr(drive, "limits", _limits)
    monkeypatch.setattr(knowledge._bytes, "is_storage_enabled", lambda: False)
    kb = dataclasses.replace(await _kb(), manager=False)
    await save_text(space, "notes.md", "hello")
    actor = person_of(space)
    done = await knowledge.publish(
        kb, actor, knowledge.DriveSource(space, "notes.md"), title="Notes"
    )
    assert done.created and done.publication["title"] == "Notes"
    with pytest.raises(DriveError) as refused:
        await drive.write(kb, "x.md", b"x", actor=actor)
    assert refused.value.code == "read_only"
    with pytest.raises(DriveError) as refused:
        await drive.trash(kb, "notes.md", actor=actor)
    assert refused.value.code == "read_only"
    with pytest.raises(DriveError) as refused:
        await drive.copy(space, "notes.md", kb, "copy.md", actor=actor)
    assert refused.value.code == "read_only"
    # A thread's page, and an update of it from another rendering.
    thread = str(uuid.uuid4())
    await fetch(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index)"
        " VALUES (%(t)s, %(w)s, 'completed', 0) RETURNING 1",
        {"t": thread, "w": str(seed_workspace["workspace_id"])},
    )
    _rendered(monkeypatch, "A thread", "# Hi\n", thread)
    text = await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}))
    assert text.created and (await _live(kb, "A thread.md")).head_seq == 1
    _rendered(monkeypatch, "Renamed since", "# Hi again\n", thread)
    updated = await knowledge.publish(
        kb, actor, knowledge.ThreadSource(thread, {}),
        update=await knowledge.to_change(kb, actor.user_id, text.root_entry_id, "changes"),
    )
    assert not updated.created and (await _live(kb, "A thread.md")).head_seq == 2
    # Someone else may not change it; its publisher may.
    other = dataclasses.replace(actor, user_id="someone-else")
    with pytest.raises(DriveError) as refused:
        await knowledge.unpublish(kb, await knowledge.live_rows(kb, done.root_entry_id), other)
    assert refused.value.code == "forbidden"
    # Named by its path as by its id.
    await knowledge.unpublish(kb, await knowledge.live_rows(kb, "notes.md"), actor)
    assert await _live(kb, "notes.md") is None


async def test_a_published_thread_holds_what_was_written_and_not_what_the_agent_was_given(
    space, seed_workspace, transcript_rows, monkeypatch  # noqa: F811
):
    from harness.agent.transcript.render import render_segment
    from langchain_core.messages import AIMessage, HumanMessage
    from src.server.database import thread_transcripts
    from src.server.database.artifacts import ClaimedComment
    from src.server.services.artifacts.comments import render_message

    kb = await _service_kb(monkeypatch)
    thread, actor = str(uuid.uuid4()), person_of(space)
    await fetch(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index)"
        " VALUES (%(t)s, %(w)s, 'completed', 0) RETURNING 1",
        {"t": thread, "w": str(seed_workspace["workspace_id"])},
    )
    comment = ClaimedComment(
        comment_id=str(uuid.uuid4()), artifact_id="a", workspace_id="w", kind="file", path="secret/memo.html",
        place="secret/memo.html", title="Memo", number=1, anchor={"kind": "text", "quote": "secret words"},
        delivered=["Say why it fell"],
    )
    sent = render_message("Tighten this", [comment]).text
    read = f"[Attached PDF: memo.pdf (saved to secret/memo.pdf)]\n{sent}\n\n<system-reminder>\nsecret shares\n</system-reminder>"
    await fetch(
        "INSERT INTO conversation_queries (conversation_query_id, conversation_thread_id,"
        " turn_index, content, type, metadata, created_at)"
        " VALUES (gen_random_uuid(), %(t)s, 0, %(c)s, 'initial', %(m)s::jsonb, now())"
        " RETURNING 1",
        {"t": thread, "c": sent, "m": json.dumps({
            "artifact_comments": {"note": "Tighten this"}, "attachments": [{"name": "memo.pdf", "type": "pdf"}],
        })},
    )
    turn = render_segment(1, [HumanMessage(id="h", content=read), AIMessage(id="a", content="Done.")])
    await thread_transcripts.save_stored(thread, "", space.user_id, thread_transcripts.StoredTranscript(
        fingerprint="f", checkpoint_id=None, manifest="{}",
        files={"turn-0001.jsonl": (turn.sha256, len(turn.data))}, inline={"turn-0001.jsonl": turn.data},
    ))
    page = await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}))
    (row,) = await fetch(
        "SELECT convert_from(c.content, 'UTF8') AS text FROM drive_versions v"
        " JOIN drive_contents c ON c.sha256 = v.sha256 WHERE v.entry_id = %(e)s",
        {"e": page.root_entry_id},
    )
    assert "Tighten this\n\nSay why it fell\n*(file attached: memo.pdf)*\n\n**Agent**\n\nDone.\n" in row["text"]
    assert "secret" not in row["text"]
    assert page.publication["title"] == "Tighten this Say why it fell"


@pytest.mark.parametrize("borrowed", [False, True])
@pytest.mark.parametrize("stored", [False, True])
async def test_publish_refuses_side_chat_turns_even_through_a_fork(
    space, seed_workspace, monkeypatch, borrowed, stored  # noqa: F811
):
    from unittest.mock import AsyncMock

    monkeypatch.setattr(drive, "limits", _limits)
    monkeypatch.setattr(knowledge._bytes, "is_storage_enabled", lambda: stored)
    monkeypatch.setattr(knowledge._bytes, "kept_as_text", lambda *_: not stored)
    upload = AsyncMock()
    monkeypatch.setattr(knowledge._bytes, "upload", upload)
    kb = await _kb()
    side, fork = str(uuid.uuid4()), str(uuid.uuid4())
    await fetch(
        """INSERT INTO conversation_threads
            (conversation_thread_id, workspace_id, current_status, thread_index, metadata)
            VALUES (%(side)s, %(w)s, 'completed', 0, '{"fork":{"kind":"side_chat"}}'),
                   (%(fork)s, %(w)s, 'completed', 1, '{}') RETURNING 1""",
        {"side": side, "fork": fork, "w": str(seed_workspace["workspace_id"])},
    )
    _rendered(monkeypatch, "Private", "Aside", side)
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(
            kb, person_of(space), knowledge.ThreadSource(fork if borrowed else side, {})
        )
    assert refused.value.code == ("changed" if borrowed else "not_found")
    upload.assert_not_awaited()
    assert await _live(kb, "Private.md") is None


def _rendered(monkeypatch, title: str, markdown: str, thread_id: str) -> None:
    """A thread's page as ``thread_page`` would render it."""
    from src.server.services.drive import thread_page

    async def render(*_args, **_kwargs):
        return thread_page.ThreadPage(title, markdown, [thread_id])

    monkeypatch.setattr(thread_page, "thread_markdown", render)


async def _limits(*_args, **_kwargs):
    return LIMITS


async def test_a_withdrawn_file_counts_as_live_until_its_entry_is_unpublished(space, db_conn):  # noqa: F811
    org = _org()
    kb = await _kb(org)
    await save_text(space, "g/a.md", "aaaa")
    await save_text(space, "g/b.md", "bbbbbbb")
    first, _ = await _publish(space, kb, "g")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "g/b.md", person_of(space), None, False)
    second, _ = await _publish(space, kb, "g", root=first.root.entry_id)
    (withdrawn,) = second.withdrawn
    # The entry's history: in the allowance and the organization's pool.
    assert (await reads.usage(kb.space_id))[:2] == (11, 0)
    assert (await spaces.org_bytes(org))[kb.space_id] == 11
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted
    async with writes.upkeep(kb.space_id, LIMITS) as tx:
        assert await retention.reconcile(tx) == {}
        # Never purged as a deleted file's notice.
        assert await trash.purge(tx, None, None, entry_id=withdrawn) == 0

    trash_id = str(uuid.uuid4())
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await publishing.unpublish(tx, await tx.live(entry_id=first.root.entry_id), person_of(space), trash_id)
    assert (await reads.usage(kb.space_id))[:2] == (0, 11)
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted
    async with writes.upkeep(kb.space_id, LIMITS) as tx:
        assert await retention.reconcile(tx) == {}
        assert await trash.purge(tx, trash_id, None) == 3
    assert (await reads.usage(kb.space_id))[:2] == (0, 0)
    assert await fetch(
        "SELECT 1 FROM drive_entries WHERE entry_id = %(id)s", {"id": withdrawn}
    ) == []
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted


async def test_sources_differ_answers_a_page_in_one_read(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "same/a.md", "a")
    await save_text(space, "moved/b.md", "b")
    await save_text(space, "Gone.md", "g")
    same, s_row = await _publish(space, kb, "same")
    moved, m_row = await _publish(space, kb, "moved")
    gone, g_row = await _publish(space, kb, "Gone.md")
    await save_text(space, "moved/c.md", "c")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "Gone.md", person_of(space), None, False)
    items = [
        (p.root.entry_id, space.space_id, row["source_entry_id"])
        for p, row in ((same, s_row), (moved, m_row), (gone, g_row))
    ]
    assert await publications.sources_differ(kb.space_id, items) == {
        same.root.entry_id: False,
        moved.root.entry_id: True,
        gone.root.entry_id: None,
    }
    assert await publications.sources_differ(kb.space_id, []) == {}
    # An entry asked for in another knowledge base is gone from this one.
    other = await _kb()
    assert await publications.sources_differ(other.space_id, items[:1]) == {
        same.root.entry_id: None
    }


async def test_live_only_content_is_what_a_live_entry_references(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "g/a.md", "first")
    await save_text(space, "g/b.md", "withdrawn")
    first, _ = await _publish(space, kb, "g")
    await save_text(space, "g/a.md", "second")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "g/b.md", person_of(space), None, False)
    await _publish(space, kb, "g", root=first.root.entry_id)

    async def found(text, live_only):
        return await reads.content_by_sha(kb.space_id, f"sha-{text}", live_only=live_only)

    # The head and an earlier version of a live file.
    assert await found("second", True) is not None
    assert await found("first", True) is not None
    # A withdrawn file's bytes: found by digest only without the filter.
    assert await found("withdrawn", True) is None
    assert await found("withdrawn", False) is not None
    trash_id = str(uuid.uuid4())
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await publishing.unpublish(tx, await tx.live(entry_id=first.root.entry_id), person_of(space), trash_id)
    assert await found("second", True) is None and await found("first", True) is None
    assert await found("second", False) is not None


async def _publish_thread(kb, actor, thread_id, text, *, root=None, borrowed=()):
    ref, data = ref_of(text)
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await tx.retain(ref, data=data)
        published = await publishing.publish_bytes(tx, f"{text}.md", ref, actor, root_id=root)
        await publications.record(
            tx,
            root_entry_id=published.root.entry_id,
            title=text,
            summary="",
            publisher_id=actor.user_id,
            note=None,
            source={
                "source_kind": "thread",
                "source_thread_id": thread_id,
                "source_thread_ids": [*borrowed, thread_id],
            },
            produced=published.produced,
        )
    return published.root.entry_id


async def _owes(write) -> list[tuple[str, str]]:
    """The roots of the takedown job ``write`` owes on its own transaction,
    taken off the outbox again; none for no job."""
    from src.server.database.pool import get_db_connection

    async with get_db_connection() as conn, conn.transaction():
        await write(conn)
    jobs = await fetch(
        "DELETE FROM hook_outbox WHERE hook_type = %(t)s RETURNING payload",
        {"t": publications.TAKEDOWN_HOOK},
    )
    assert len(jobs) <= 1
    return [(r["space_id"], r["root_entry_id"]) for j in jobs for r in j["payload"]["roots"]]


async def test_the_takedown_owed_names_every_entry_left_that_a_thread_or_workspace_fed(
    space, seed_workspace  # noqa: F811
):
    kb, team_kb = await _kb(), await spaces.team_space(_org(), "t", "T", purpose="knowledge")
    actor = person_of(space)
    workspace = str(seed_workspace["workspace_id"])
    t1, t2, t3, elsewhere = (str(uuid.uuid4()) for _ in range(4))
    for n, thread in enumerate((t1, t2, t3)):
        await fetch(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index)"
            " VALUES (%(t)s, %(w)s, 'completed', %(n)s) RETURNING 1",
            {"t": thread, "w": workspace, "n": n},
        )
    # Published from t1, then updated from t2: t1 still fed it.
    both = await _publish_thread(kb, actor, t1, "one")
    await _publish_thread(kb, actor, t2, "one again", root=both)
    in_team = await _publish_thread(team_kb, actor, t2, "two")
    taken_down = await _publish_thread(kb, actor, t3, "three")
    await _publish_thread(kb, actor, elsewhere, "four")
    # A fork outside the workspace whose page shows t3's turns.
    forked = await _publish_thread(kb, actor, str(uuid.uuid4()), "five", borrowed=[t3])
    async with writes.locked(kb.space_id, LIMITS) as tx:
        await publishing.unpublish(tx, await tx.live(entry_id=taken_down), actor, str(uuid.uuid4()))

    def owes_thread(thread):
        return _owes(lambda conn: publications.owe_takedown_of_thread(conn, thread, by="maya"))

    def owes_workspace(reason, ws=workspace):
        return _owes(
            lambda conn: publications.owe_takedown_of_workspace(conn, ws, by="maya", reason=reason)
        )

    assert await owes_thread(t1) == [(kb.space_id, both)]
    assert sorted(await owes_thread(t2)) == sorted(
        [(kb.space_id, both), (team_kb.space_id, in_team)]
    )
    # One unpublished into the trash is owed while it is there.
    assert sorted(await owes_thread(t3)) == sorted(
        [(kb.space_id, taken_down), (kb.space_id, forked)]
    )
    # A personal workspace's work owes nothing.
    assert await owes_workspace("workspace_deleted") == []
    holder = f"shared-{uuid.uuid4()}"
    await fetch(
        "WITH h AS (INSERT INTO users (user_id, auth_provider)"
        " VALUES (%(h)s, 'shared_workspace') RETURNING user_id)"
        " INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by, share_out)"
        " SELECT %(w)s, user_id, 'org', %(u)s, 'members' FROM h RETURNING 1",
        {"w": workspace, "h": holder, "u": seed_workspace["user_id"]},
    )
    every = sorted([
        (kb.space_id, both), (team_kb.space_id, in_team), (kb.space_id, forked),
        (kb.space_id, taken_down),
    ])
    assert sorted(await owes_workspace("workspace_deleted")) == every
    # Kept inside only once its rule in force is "no one".
    assert await owes_workspace("kept_in") == []
    await fetch(
        "UPDATE shared_workspaces SET share_out = 'none' WHERE workspace_id = %(w)s RETURNING 1",
        {"w": workspace},
    )
    assert sorted(await owes_workspace("kept_in")) == every
    assert await owes_workspace("kept_in", str(uuid.uuid4())) == []


async def _service_kb(monkeypatch):
    monkeypatch.setattr(drive, "limits", _limits)
    monkeypatch.setattr(knowledge._bytes, "is_storage_enabled", lambda: False)
    return dataclasses.replace(await _kb(), manager=False)


async def test_a_privacy_takedown_purges_a_forks_entry_and_runs_again_safely(
    space, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)
    source, fork = str(uuid.uuid4()), str(uuid.uuid4())
    root = await _publish_thread(kb, actor, fork, "forked", borrowed=[source])
    job = {
        "payload": {
            "roots": [{"space_id": kb.space_id, "root_entry_id": root}],
            "by": "maya",
            "reason": "thread_private",
        }
    }
    await knowledge_takedown.run_job(job)
    # Deleted for good: no manager reads it from the trash.
    assert await drive.trashed(dataclasses.replace(kb, manager=True)) == []
    left = await fetch(
        "SELECT count(*) AS n FROM drive_entries WHERE space_id = %(s)s", {"s": kb.space_id}
    )
    assert left[0]["n"] == 0
    rows = await fetch(
        "SELECT unpublished_by FROM kb_entries WHERE root_entry_id = %(r)s", {"r": root}
    )
    assert rows == [{"unpublished_by": "maya"}]
    # Run again, as a retry would: what is down already is done.
    await knowledge_takedown.run_job(job)


async def test_a_new_entry_is_one_name_at_the_top_never_inside_another(
    space, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    await save_text(space, "dir/a.md", "a")
    await save_text(space, "b.md", "b")
    actor = person_of(space)
    await knowledge.publish(kb, actor, knowledge.DriveSource(space, "dir"))
    for to in ("dir/b.md", "other/b.md"):
        with pytest.raises(DriveError) as refused:
            await knowledge.publish(kb, actor, knowledge.DriveSource(space, "b.md"), to=to)
        assert refused.value.code == "invalid"
    assert await _live(kb, "other") is None and await _live(kb, "dir/b.md") is None
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(kb, actor, knowledge.DriveSource(space, "b.md"), to="dir")
    assert refused.value.code == "exists"


async def test_an_update_never_publishes_another_file_that_took_its_sources_path(
    space, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)

    async def reach(user_id, ref):
        return space

    monkeypatch.setattr(drive, "reach", reach)

    async def update(path: str | None = None):
        """An update from ``path``, or from the source it records."""
        rows = await knowledge.to_change(kb, actor.user_id, done.root_entry_id, "changes")
        if path is not None:
            source = knowledge.DriveSource(space, path)
        else:
            source = await knowledge.stored_drive_source(actor.user_id, rows[-1])
        by_path = await knowledge.to_change(kb, actor.user_id, "plan.md", "changes")
        await knowledge.check(kb, by_path[-1], source)
        return await knowledge.publish(kb, actor, source, update=rows)

    await save_text(space, "plan.md", "v1")
    done = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "plan.md"))
    await drive.move(space, "plan.md", "archive-plan.md")
    await save_text(space, "plan.md", "someone else's file")
    with pytest.raises(DriveError) as refused:
        await update("plan.md")
    assert refused.value.code == "source_moved"
    assert refused.value.details["current_path"] == "archive-plan.md"
    assert (await _live(kb, "plan.md")).head_seq == 1
    # From where it is now, the update lands; with no source named, the
    # entry's own is followed there.
    await save_text(space, "archive-plan.md", "v2")
    await update()
    assert (await _live(kb, "plan.md")).head_seq == 2
    await save_text(space, "archive-plan.md", "v3")
    await update("archive-plan.md")
    assert (await _live(kb, "plan.md")).head_seq == 3
    # A source gone from its space gives way to the file at its path, as an
    # editor's atomic save leaves it.
    await drive.trash(space, "archive-plan.md", actor=actor)
    await save_text(space, "archive-plan.md", "v4")
    await update()
    assert (await _live(kb, "plan.md")).head_seq == 4


async def test_an_update_follows_its_recorded_source_moved_again_after_it_was_found(
    space, monkeypatch  # noqa: F811
):
    """An update that names no source finds its recorded source where it is,
    then publishes that entry wherever it is under the lock: moved again in
    between, with another file saved where it was found, the entry's own
    source is published, never the file that took its path."""
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)

    async def reach(user_id, ref):
        return space

    monkeypatch.setattr(drive, "reach", reach)
    await save_text(space, "plan.md", "v1")
    done = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "plan.md"))
    await drive.move(space, "plan.md", "b.md")
    rows = await knowledge.to_change(kb, actor.user_id, done.root_entry_id, "changes")
    source = await knowledge.stored_drive_source(actor.user_id, rows[-1])
    assert source.path == "b.md"
    await drive.move(space, "b.md", "c.md")
    await save_text(space, "c.md", "v2")
    await save_text(space, "b.md", "someone else's file")
    await knowledge.publish(kb, actor, source, update=rows)
    entry = await _live(kb, "plan.md")
    assert entry.head_seq == 2 and entry.sha256 == ref_of("v2")[0].sha256
    now = await knowledge.live_rows(kb, done.root_entry_id)
    assert now[-1]["source_path"] == "c.md"


async def test_a_picked_item_is_what_is_published_whatever_took_its_path(
    space, monkeypatch  # noqa: F811
):
    """The app names the item a person picked. Moved since, before the publish
    is checked or after, it is published from where it is; gone, nothing at
    its path stands in for it."""
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)

    await save_text(space, "plan.md", "mine")
    plan = (await drive.stat(space, "plan.md")).entry_id
    await drive.move(space, "plan.md", "old/plan.md")
    await save_text(space, "plan.md", "someone else's file")
    source = await knowledge.picked_drive_source(space, "plan.md", plan)
    assert source.path == "old/plan.md"
    await knowledge.check(kb, None, source)
    await drive.move(space, "old/plan.md", "archive/plan.md")
    await save_text(space, "old/plan.md", "another's file")
    await knowledge.publish(kb, actor, source)
    entry = await _live(kb, "plan.md")
    assert entry.sha256 == ref_of("mine")[0].sha256

    await save_text(space, "notes.md", "mine")
    notes = (await drive.stat(space, "notes.md")).entry_id
    source = await knowledge.picked_drive_source(space, "notes.md", notes)
    await drive.trash(space, "notes.md", actor=actor)
    await save_text(space, "notes.md", "someone else's file")
    for refuse in (
        knowledge.picked_drive_source(space, "notes.md", notes),
        knowledge.publish(kb, actor, source),
    ):
        with pytest.raises(DriveError) as refused:
            await refuse
        assert refused.value.code == "not_found"
    assert await _live(kb, "notes.md") is None


async def test_a_listing_tells_its_publisher_which_sources_changed(
    space, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)

    async def reach(user_id, ref):
        return space

    monkeypatch.setattr(drive, "reach", reach)
    for name in ("a.md", "b.md"):
        await save_text(space, name, name)
        await knowledge.publish(kb, actor, knowledge.DriveSource(space, name))
    await save_text(space, "b.md", "b changed")
    listed, _ = await knowledge_reads.entries(kb, actor.user_id)
    assert {e["path"]: e["source_changed"] for e in listed} == {"a.md": False, "b.md": True}
    others, _ = await knowledge_reads.entries(kb, "someone-else")
    assert {e["source_changed"] for e in others} == {None}


async def test_a_managers_purge_and_the_consoles_takedown_leave_nothing_behind(
    space, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)
    await save_text(space, "dir/a.md", "a")
    await save_text(space, "dir/b.md", "b")
    first = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "dir"))
    await drive.trash(space, "dir/b.md", actor=actor)
    await knowledge.publish(
        kb, actor, knowledge.DriveSource(space, "dir"),
        update=await knowledge.live_rows(kb, first.root_entry_id),
    )
    trash_id = await knowledge.unpublish(
        kb, await knowledge.live_rows(kb, first.root_entry_id), actor
    )
    with pytest.raises(DriveError) as member:
        await drive.trashed(kb)
    assert member.value.code == "forbidden"
    manager = dataclasses.replace(kb, manager=True)
    assert [i.trash_id for i in await drive.trashed(manager)] == [trash_id]
    assert await drive.purge(manager, trash_id) == 3  # the folder, a.md and the withdrawn b.md
    assert await drive.trashed(manager) == []

    # The console's takedown purges at once.
    await save_text(space, "c.md", "c")
    second = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "c.md"))
    await knowledge_takedown.unpublish_for_console(
        second.root_entry_id, org_id=kb.org_id, actor_id="admin-1"
    )
    assert await drive.trashed(manager) == []
    left = await fetch(
        "SELECT count(*) AS n FROM drive_entries WHERE space_id = %(s)s", {"s": kb.space_id}
    )
    assert left[0]["n"] == 0


async def test_a_console_takedown_of_an_entry_unpublished_meanwhile_purges_its_trash(
    space, monkeypatch  # noqa: F811
):
    """The console found the entry live; its publisher unpublished it before
    the takedown took the knowledge base's lock. It is taken from the trash,
    not left there for its days."""
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)
    await save_text(space, "c.md", "c")
    done = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "c.md"))
    found = await publications.entry(None, root=done.root_entry_id)
    trash_id = await knowledge.unpublish(
        kb, await knowledge.live_rows(kb, done.root_entry_id), actor
    )
    monkeypatch.setattr(knowledge_takedown.publications, "entry", _returns(found))
    assert await knowledge_takedown.unpublish_for_console(
        done.root_entry_id, org_id=kb.org_id, actor_id="admin-1"
    ) == trash_id
    assert await drive.trashed(dataclasses.replace(kb, manager=True)) == []
    left = await fetch(
        "SELECT count(*) AS n FROM drive_entries WHERE space_id = %(s)s", {"s": kb.space_id}
    )
    assert left[0]["n"] == 0
    # Nothing of it left: a second takedown finds none.
    with pytest.raises(DriveError) as gone:
        await knowledge_takedown.unpublish_for_console(
            done.root_entry_id, org_id=kb.org_id, actor_id="admin-1"
        )
    assert gone.value.code == "not_found"


def _returns(value):
    async def read(*_args, **_kwargs):
        return value

    return read


async def test_an_update_or_unpublish_read_before_another_publish_changes_nothing(
    space, seed_workspace, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)
    await save_text(space, "plan.md", "v1")
    done = await knowledge.publish(kb, actor, knowledge.DriveSource(space, "plan.md"), title="One")
    read = await knowledge.live_rows(kb, done.root_entry_id)
    # Another session republishes, the same bytes too, while ``read`` waits.
    await knowledge.publish(
        kb, actor, knowledge.DriveSource(space, "plan.md"), title="Two", update=read
    )
    await save_text(space, "plan.md", "v2")
    with pytest.raises(DriveError) as stale:
        await knowledge.publish(kb, actor, knowledge.DriveSource(space, "plan.md"), update=read)
    assert stale.value.code == "changed"
    with pytest.raises(DriveError) as stale:
        await knowledge.unpublish(kb, read, actor)
    assert stale.value.code == "changed"
    now = await knowledge.live_rows(kb, done.root_entry_id)
    assert [(r["seq"], r["title"]) for r in now] == [(1, "One"), (2, "Two")]
    assert (await _live(kb, "plan.md")).head_seq == 1
    # A thread's update is held to the same; a takedown takes it down as it is.
    thread = str(uuid.uuid4())
    await fetch(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index)"
        " VALUES (%(t)s, %(w)s, 'completed', 0) RETURNING 1",
        {"t": thread, "w": str(seed_workspace["workspace_id"])},
    )
    _rendered(monkeypatch, "Notes", "# Hi\n", thread)
    page = await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}))
    old = await knowledge.live_rows(kb, page.root_entry_id)
    await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}), update=old)
    with pytest.raises(DriveError) as stale:
        await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}), update=old)
    assert stale.value.code == "changed"
    await knowledge.take_down_entry(kb, old[0]["root_entry_id"], actor, {})
    assert await _live(kb, "Notes.md") is None


async def test_a_threads_update_keeps_the_entrys_title_unless_sent_one(
    space, seed_workspace, monkeypatch  # noqa: F811
):
    kb = await _service_kb(monkeypatch)
    actor = person_of(space)
    thread = str(uuid.uuid4())
    await fetch(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index)"
        " VALUES (%(t)s, %(w)s, 'completed', 0) RETURNING 1",
        {"t": thread, "w": str(seed_workspace["workspace_id"])},
    )
    _rendered(monkeypatch, "Original", "# Hi\n", thread)
    source = knowledge.ThreadSource(thread, {})
    done = await knowledge.publish(kb, actor, source, title="Checklist")
    assert done.publication["title"] == "Checklist"

    async def update(**kwargs):
        rows = await knowledge.live_rows(kb, done.root_entry_id)
        return (await knowledge.publish(kb, actor, source, update=rows, **kwargs)).publication

    assert (await update())["title"] == "Checklist"
    assert (await update(title="Renamed"))["title"] == "Renamed"
    # A new entry from the thread is named by its page.
    other = await knowledge.publish(kb, actor, knowledge.ThreadSource(thread, {}))
    assert other.publication["title"] == "Original"
