"""Publishing to a knowledge base, and unpublishing from one.

A publish (``publish``) is a copy the first time (``copies``); again, it
brings an entry already published up to its source: a new version of each
file whose bytes differ, a new file for each new path, and each file or
folder the source no longer has withdrawn from the entry (deleted from
every listing, never in the trash, its versions kept). Bytes the knowledge
base holds already are not copied again, so publishing an unchanged source
writes nothing but the record (``publications.record``, the caller's).
Unpublishing (``unpublish``) puts the entry and everything withdrawn from it
in the trash and ends its record.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from src.server.database.drive import publications, retention, trash
from src.server.database.drive.copies import (
    Blob,
    actor_params,
    carried,
    insert,
    land,
    marked_as,
    subtree,
)
from src.server.database.drive.keys import check, path_key, split_path
from src.server.database.drive.records import ACTOR_COLUMNS, Actor, DriveError, Entry, a_file

if TYPE_CHECKING:
    from src.server.database.drive.writes import ContentRef, Tx


@dataclass(frozen=True)
class Published:
    """What a publish left in the knowledge base."""

    #: The entry's top: the published file, or folder.
    root: Entry
    #: Every entry the publish made new, which an update may leave empty.
    made: list[Entry]
    #: The store's bytes the knowledge base had no row for as this ran
    #: (``copies.Landed.blobs``).
    blobs: list[Blob]
    #: Each file the entry holds now, by id, and the version it stands at.
    produced: dict[str, int]
    #: Files and folders the source no longer has, withdrawn from the entry.
    withdrawn: list[str]
    #: The source's top in its own space; None for bytes published as they
    #: were given (``publish_bytes``).
    source_id: str | None = None


#: A new version of each of the files ``%(ids)s``, their source's head
#: (``%(srcs)s``, in the same order) as the publish's, one past their head.
_REPUBLISHED_VERSIONS_SQL = f"""
    INSERT INTO drive_versions (entry_id, space_id, seq, sha256, byte_len, content_type,
                                is_text, {", ".join(ACTOR_COLUMNS.values())})
    SELECT u.id, %(space)s, d.head_seq + 1, v.sha256, v.byte_len, v.content_type, v.is_text,
           {", ".join(f"%({field})s" for field in ACTOR_COLUMNS)}
      FROM unnest(%(ids)s::uuid[], %(srcs)s::uuid[]) AS u(id, src)
      JOIN drive_entries d ON d.entry_id = u.id
      JOIN drive_entries s ON s.entry_id = u.src
      JOIN drive_versions v ON v.entry_id = s.entry_id AND v.seq = s.head_seq
"""

_REPUBLISHED_HEADS_SQL = """
    UPDATE drive_entries SET head_seq = head_seq + 1, modified_at = now(), changed_seq = %(seq)s
     WHERE entry_id = ANY(%(ids)s::uuid[])
"""

#: A withdrawal: deleted from every listing, with no trash item, so neither
#: the sweep (``records.EXPIRED_SQL``) nor the trash's bound purges it.
_WITHDRAW_SQL = """
    UPDATE drive_entries SET deleted_at = now(), ended = 'withdrawn', deleted_by = %(by)s,
           changed_seq = %(seq)s
     WHERE space_id = %(space)s AND deleted_at IS NULL AND entry_id = ANY(%(ids)s::uuid[])
"""


async def publish(
    src: Tx,
    dst: Tx,
    path: str,
    to: str,
    actor: Actor,
    *,
    owner: str,
    root_id: str | None = None,
) -> Published:
    """Publish the entry at ``path`` in ``src``'s space to ``dst``'s, a
    knowledge base: with no ``root_id``, a copy at ``to`` (``exists`` where
    the name is taken); with one, an update of that entry to what the source
    holds now."""
    if src.space_id == dst.space_id:
        raise DriveError("invalid", "A knowledge base entry is published from another space")
    found = await src.found(path)
    rows = await subtree(src, found)
    if root_id is None:
        landed = await land(
            src, dst, found, rows, to, actor, owner=owner, keep_both=False, moved=False
        )
        produced = {e.entry_id: e.head_seq for e in landed.made if e.head_seq is not None}
        return Published(landed.entry, landed.made, landed.blobs, produced, [], found.entry_id)
    root = await dst.live(entry_id=root_id)
    if root is None:
        raise DriveError("not_found", "No such entry")
    if root.kind != found.kind:
        raise other_kind(found, root)
    blobs = await carried(src, dst, rows, owner)
    current = await subtree(dst, root)
    plan = _plan(root, found, rows, current)
    # Nothing to write takes no change number here; the record moves the
    # entry's top (``publications.record``). What leaves goes first: a name
    # an entry of the other kind held is free for the new one.
    if plan.withdrawn:
        await dst.cur.execute(
            _WITHDRAW_SQL,
            {"by": actor.user_id, "seq": await dst.seq(), "space": dst.space_id,
             "ids": plan.withdrawn},
        )
    made: list[str] = []
    if plan.new:
        # Each under its parent as the knowledge base spells it: the
        # folders it keeps, then those made here (``rows`` is in path order).
        stored = {path_key(h["path"]): h["path"] for h in plan.kept}
        paths: list[str] = []
        for target in plan.new_paths:
            parent, name = split_path(target)
            spelled = f"{stored[path_key(parent)]}/{name}" if parent else name
            check(spelled)
            stored[path_key(target)] = spelled
            paths.append(spelled)
        await dst.check_room(len(paths))
        made = await insert(dst, plan.new, paths, actor, moved=False)
    if plan.changed:
        ids = [held_id for held_id, _ in plan.changed]
        await dst.cur.execute(
            _REPUBLISHED_VERSIONS_SQL,
            {"ids": ids, "srcs": [source_id for _, source_id in plan.changed],
             "space": dst.space_id, **actor_params(actor)},
        )
        await dst.cur.execute(_REPUBLISHED_HEADS_SQL, {"seq": await dst.seq(), "ids": ids})
        # What each file keeps of its earlier versions follows the history
        # rule, as for any save.
        await retention.keep(dst, ids, saved=True)
        dst.written.update(ids)

    # The entry as the writes left it, matched to its source by path.
    after = {path_key(h["path"]): h for h in await subtree(dst, root)}
    produced: dict[str, int] = {}
    for r in rows:
        there = after[path_key(_target(root, found, r))]
        if r["kind"] == "file":
            produced[there["id"]] = there["head_seq"]
            # A mark changes only where the source is a memo or the file was one.
            if r["memo"] or there["memo"]:
                await marked_as(dst, await dst.entry(there["id"]), r, actor)
    # Of every entry, since the source may have a new saver and the same bytes,
    # or be a folder saved from a link where another stood.
    held = [after[path_key(_target(root, found, r))]["id"] for r in rows]
    await retention.carry_origin(dst, held, [r["id"] for r in rows])
    return Published(
        await dst.entry(root.entry_id),
        await dst.entries(made),
        blobs,
        produced,
        plan.withdrawn,
        found.entry_id,
    )


def other_kind(found: Entry, root: Entry) -> DriveError:
    """An update from a source of the other kind than the entry, a file for
    a folder or the other way, which only a new entry takes."""
    return DriveError(
        "invalid",
        f"{found.path} is a {found.kind} and the entry a {root.kind}: publish it as a new entry",
    )


def _target(root: Entry, found: Entry, row: dict[str, Any]) -> str:
    """Where a source row lands under the entry's top."""
    return root.path + row["path"][len(found.path) :]


@dataclass(frozen=True)
class _Plan:
    """What an update writes, worked out before it writes anything."""

    #: Source rows with no entry of their kind at their path, and that path.
    new: list[dict[str, Any]]
    new_paths: list[str]
    #: Each file whose bytes differ: its id and its source's.
    changed: list[tuple[str, str]]
    #: The entry's rows the source still has.
    kept: list[dict[str, Any]]
    #: The entry's rows the source no longer has: they leave the entry.
    withdrawn: list[str]


def _plan(
    root: Entry, found: Entry, rows: list[dict[str, Any]], current: list[dict[str, Any]]
) -> _Plan:
    """Match each source row to the entry's row at its path. A row of the
    other kind there (a folder that became a file, or the other way) is no
    match: the source's is new, and the entry's, with what is under it,
    is not kept, so withdrawn."""
    held = {path_key(h["path"]): h for h in current}
    new: list[dict[str, Any]] = []
    new_paths: list[str] = []
    changed: list[tuple[str, str]] = []
    kept: list[dict[str, Any]] = []
    for r in rows:
        target = _target(root, found, r)
        there = held.get(path_key(target))
        if there is None or there["kind"] != r["kind"]:
            new.append(r)
            new_paths.append(target)
            continue
        kept.append(there)
        if r["kind"] == "file" and there["sha256"] != r["sha256"]:
            changed.append((there["id"], r["id"]))
    keep = {h["id"] for h in kept}
    withdrawn = [h["id"] for h in current if h["id"] not in keep]
    return _Plan(new, new_paths, changed, kept, withdrawn)


async def publish_bytes(
    dst: Tx, to: str, ref: ContentRef, actor: Actor, *, root_id: str | None = None
) -> Published:
    """Publish content the knowledge base holds already (a thread's text,
    saved by the caller) as one file: new at ``to``, or a new version of the
    entry ``root_id`` where its bytes differ."""
    if root_id is None:
        if await dst.live(to) is not None:
            raise DriveError("exists", f"{to} already exists")
        entry = await dst.write(None, to, ref, actor)
        made = [entry]
    else:
        entry = a_file(await dst.live(entry_id=root_id))
        if entry.sha256 != ref.sha256:
            # Never folded into its head, and never a memo's check-out: a
            # published version is the publish's, whoever makes it.
            entry = await dst.append(entry, ref, actor)
        made = []
    assert entry.head_seq is not None
    return Published(entry, made, [], {entry.entry_id: entry.head_seq}, [])


async def unpublish(tx: Tx, root: Entry, actor: Actor, trash_id: str) -> None:
    """Put a knowledge base entry, and every file withdrawn from it, into the
    trash item ``trash_id``, which the sweep purges after the trash's days,
    and mark it unpublished."""
    await trash.end(tx, root, actor, trash_id, withdrawn=True)
    await publications.end(tx, root.entry_id, actor.user_id)
