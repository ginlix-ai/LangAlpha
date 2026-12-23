"""Republishing a folder to a knowledge base against real PostgreSQL: the
update is written in bulk, so its statements do not grow with the folder,
and it leaves exactly what a file-by-file update would."""

from __future__ import annotations

import dataclasses
import uuid
from contextlib import asynccontextmanager

import pytest

from src.server.database.drive import publishing, reads, spaces, trash, writes
from src.server.database.drive.reads import fetch
from tests.integration.drive_helpers import (
    LIMITS,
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


async def _kb():
    return await spaces.org_space(f"org-{uuid.uuid4().hex[:12]}", "Acme", purpose="knowledge")


class _Counting:
    """A cursor that counts the statements it runs."""

    def __init__(self, cur, seen):
        self._cur, self._seen = cur, seen

    async def execute(self, *args, **kwargs):
        self._seen["n"] += 1
        return await self._cur.execute(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._cur, name)


@asynccontextmanager
async def _counted(monkeypatch, *txs):
    """Count every statement ``txs`` run (a publish reads its source and
    writes its destination), their cursors' and the reads made through
    ``reads.fetch``."""
    seen = {"n": 0}
    fetched = reads.fetch

    async def counting_fetch(*args, **kwargs):
        seen["n"] += 1
        return await fetched(*args, **kwargs)

    with monkeypatch.context() as m:
        for tx in txs:
            m.setattr(tx, "cur", _Counting(tx.cur, seen))
        m.setattr(reads, "fetch", counting_fetch)
        yield seen


async def _publish(source, kb, path, *, root=None, monkeypatch=None):  # noqa: F811
    """``publishing.publish`` under the locks the service takes; with
    ``monkeypatch``, also the statements both sides ran."""
    actor = person_of(source)
    async with writes.locked_all({source.space_id: LIMITS, kb.space_id: LIMITS}) as txs:
        src, dst = txs[source.space_id], txs[kb.space_id]
        if monkeypatch is None:
            published = await publishing.publish(
                txs[source.space_id], dst, path, path, actor, owner=kb.bytes_owner, root_id=root
            )
            return published, None
        async with _counted(monkeypatch, src, dst) as seen:
            published = await publishing.publish(
                txs[source.space_id], dst, path, path, actor, owner=kb.bytes_owner, root_id=root
            )
    return published, seen["n"]


async def _live(sp, path):
    return await reads.live_entry(sp.space_id, path=path)


async def _republish_folder(
    source, n: int, monkeypatch, *, changed: int = 3, memos: int = 1
) -> tuple[int, dict]:
    """Publish ``n`` files under ``d<n>``, change ``changed``, add two (one
    in a new folder), delete one, mark ``memos`` of them memos, and
    republish: the statements both sides ran, and what it left."""
    kb = await _kb()
    top = f"d{n}-{changed}-{memos}"
    names = [f"{top}/{'sub/' if i % 3 == 0 else ''}f{i:02}.md" for i in range(n)]
    for i, name in enumerate(names):
        await save_text(source, name, f"{top} file {i}")
    first, _ = await _publish(source, kb, top)
    before = {name: await _live(kb, name) for name in names}

    removed, marked = names[0], names[1 : 1 + memos]
    changed = names[1 + memos : 1 + memos + changed]
    for name in changed:
        await save_text(source, name, f"{name} revised")
    added = [f"{top}/new.md", f"{top}/fresh/deep.md"]
    for name in added:
        await save_text(source, name, f"{name} new")
    async with writes.locked(source.space_id, LIMITS) as tx:
        await trash.trash(tx, removed, person_of(source), None, False)
    for name in marked:
        await mark(source, name, status="draft", tickers=["AAPL"])

    second, statements = await _publish(
        source, kb, top, root=first.root.entry_id, monkeypatch=monkeypatch
    )
    return statements, {
        "kb": kb, "names": names, "before": before, "changed": changed,
        "removed": removed, "marked": marked, "added": added, "second": second, "top": top,
    }


async def test_a_folder_republish_writes_what_changed_in_bulk(space, db_conn, monkeypatch):  # noqa: F811
    small, _ = await _republish_folder(space, 12, monkeypatch, changed=2)
    statements, r = await _republish_folder(space, 60, monkeypatch, changed=8)
    # Five times the files and four times the changed ones, the same
    # statements, the source's reads and the knowledge base's writes alike.
    # The one exception is a memo: its mark is carried over a file at a
    # time (``marked_as``), so memos, unlike files, add statements.
    assert statements == small, (small, statements)

    kb, second, before = r["kb"], r["second"], r["before"]
    produced: dict[str, int] = {}
    for name in r["names"]:
        if name == r["removed"]:
            continue
        now = await _live(kb, name)
        was = before[name]
        assert now.entry_id == was.entry_id
        if name in r["changed"]:
            assert now.head_seq == 2
            versions, _ = await reads.versions(now.entry_id, LIMITS.history)
            assert [v.seq for v in versions] == [2, 1]
            assert now.sha256 == f"sha-{name} revised"
        elif name in r["marked"]:
            assert now.head_seq == 1 and now.is_memo
        else:
            assert now == was  # untouched: no version, no change number
        produced[now.entry_id] = now.head_seq
    made = {e.path: e for e in second.made}
    assert set(made) == {*r["added"], f"{r['top']}/fresh"}
    for name in r["added"]:
        assert made[name].head_seq == 1
        produced[made[name].entry_id] = 1
    assert second.produced == produced
    assert second.withdrawn == [before[r["removed"]].entry_id]
    gone = await fetch(
        "SELECT ended FROM drive_entries WHERE entry_id = %(id)s",
        {"id": before[r["removed"]].entry_id},
    )
    assert gone == [{"ended": "withdrawn"}]
    kept, counted = await counts_of(db_conn, kb.space_id)
    assert kept == counted


async def test_a_republish_carries_each_memo_mark_on_its_own(space, monkeypatch):  # noqa: F811
    """The exception to the bulk write: ``marked_as`` reads and writes per
    memo, so a republish runs more statements for more memos."""
    one, _ = await _republish_folder(space, 12, monkeypatch, memos=1)
    three, _ = await _republish_folder(space, 12, monkeypatch, memos=3)
    assert three > one, (one, three)


async def test_a_republish_replaces_a_folder_that_became_a_file(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "k/x/a.md", "a")
    await save_text(space, "k/x/b.md", "b")
    await save_text(space, "k/y.md", "y")
    first, _ = await _publish(space, kb, "k")
    old = {p: (await _live(kb, p)).entry_id for p in ("k/x", "k/x/a.md", "k/x/b.md")}
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "k/x", person_of(space), None, False)
    await save_text(space, "k/x", "now a file")
    second, _ = await _publish(space, kb, "k", root=first.root.entry_id)
    assert sorted(second.withdrawn) == sorted(old.values())
    x = await _live(kb, "k/x")
    assert x.kind == "file" and x.head_seq == 1 and x.entry_id not in old.values()
    assert [e.path for e in second.made] == ["k/x"]
    y = await _live(kb, "k/y.md")
    assert second.produced == {x.entry_id: 1, y.entry_id: 1}


async def test_a_republish_remembers_who_saved_what_it_brings(space):  # noqa: F811
    """The entry's own versions name only its publisher, and a link to a copy
    of it keeps out the secrets of everyone who saved the bytes."""
    kb = await _kb()
    await save_text(space, "k/a.md", "one")
    first, _ = await _publish(space, kb, "k")
    ref, data = ref_of("a teammate's")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.save("k/a.md", ref, dataclasses.replace(person_of(space), user_id="mate"), data=data)
    await _publish(space, kb, "k", root=first.root.entry_id)
    a = await _live(kb, "k/a.md")
    assert a.head_seq == 2
    assert await reads.writers_of([a.entry_id]) == {space.user_id, "mate"}
    # Someone else's identical file put over the source is no new version.
    other = dataclasses.replace(person_of(space), user_id="other")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.save("k-new.md", ref, other, data=data)
        await tx.rename("k-new.md", "k/a.md", person_of(space), replace=True)
    await _publish(space, kb, "k", root=first.root.entry_id)
    a = await _live(kb, "k/a.md")
    assert a.head_seq == 2
    assert await reads.writers_of([a.entry_id]) == {space.user_id, "mate", "other"}


async def test_a_republish_keeps_the_knowledge_base_spelling_of_a_folder(space):  # noqa: F811
    kb = await _kb()
    await save_text(space, "Case/Sub/a.md", "a")
    first, _ = await _publish(space, kb, "Case")
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.move("Case/Sub", "Case/SUB")
    await save_text(space, "Case/SUB/b.md", "b")
    second, _ = await _publish(space, kb, "Case", root=first.root.entry_id)
    assert [e.path for e in second.made] == ["Case/Sub/b.md"]
    assert second.withdrawn == []


async def test_a_publish_marks_what_its_source_got_from_a_link(space):  # noqa: F811
    """As it lands, and where a copy from a link has since taken a file's or a
    folder's place in the source, whether or not its bytes are the same."""
    kb = await _kb()
    for path in ("desk/own.md", "desk/page/a.html", "desk/page/b.html"):
        await save_text(space, path, path)
    first, _ = await _publish(space, kb, "desk")
    assert await marked_from_link(kb) == set()
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash.trash(tx, "desk/page", person_of(space), None, False)
    for path, text in (("a.html", "desk/page/a.html"), ("b.html", "theirs"), ("c.html", "theirs too")):
        await save_text(space, f"desk/page/{path}", text)
    await mark_from_link(space, "desk/page")
    page = {"desk/page", "desk/page/a.html", "desk/page/b.html", "desk/page/c.html"}
    await _publish(space, kb, "desk", root=first.root.entry_id)
    assert await marked_from_link(kb) == page
    fresh = await _kb()
    await _publish(space, fresh, "desk")
    assert await marked_from_link(fresh) == page
