"""Reading a knowledge base's entries as the caller sees them: the newest
publish of each, its first publisher, whether the caller may change it, and,
to whoever published its latest version, where it came from and whether
that changed since. An entry is named by its id or its path.
"""

from __future__ import annotations

from typing import Any

from src.server.database.drive import publications
from src.server.database.drive.records import DriveError, Space
from src.server.services.drive import knowledge
from src.server.services.drive import service as drive


def _source_of(row: dict[str, Any]) -> dict[str, Any]:
    if row["source_kind"] == "thread":
        return {"kind": "thread", "thread_id": row["source_thread_id"]}
    return {
        "kind": "drive",
        "space_id": row["source_space_id"],
        "entry_id": row["source_entry_id"],
        "path": row["source_path"],
    }


async def _sources_changed(
    space: Space, user_id: str, rows: list[dict[str, Any]]
) -> dict[str, bool | None]:
    """By root, whether the Drive entry each of ``rows`` (the caller's own
    latest publishes) came from differs from the entry now: one reach per
    source space and one read for the page. Left out for a thread, a source
    gone, or one in a space the caller no longer reaches."""
    drive_rows = [r for r in rows if r["source_kind"] == "drive"]
    reached: dict[str, bool] = {}
    for source_space in {r["source_space_id"] for r in drive_rows}:
        try:
            await drive.reach(user_id, source_space)
            reached[source_space] = True
        except DriveError:
            reached[source_space] = False
    return await publications.sources_differ(
        space.space_id,
        [
            (r["root_entry_id"], r["source_space_id"], r["source_entry_id"])
            for r in drive_rows
            if reached[r["source_space_id"]]
        ],
    )


async def _views(space: Space, user_id: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Entries as the caller sees them, from their newest rows with their
    first publisher and their top (``publications.live_entries``' columns):
    the source only to whoever published the latest version, with whether
    it changed since (``_sources_changed``)."""
    names = await drive.names(r["first_publisher_id"] for r in rows)
    changed = await _sources_changed(space, user_id, [r for r in rows if r["publisher_id"] == user_id])
    out = []
    for row in rows:
        mine = row["publisher_id"] == user_id
        first = row["first_publisher_id"]
        out.append(
            {
                "root_entry_id": row["root_entry_id"],
                "path": row["path"],
                "kind": row["kind"],
                "memo": row["memo"],
                "title": row["title"],
                "summary": row["summary"],
                "publisher_id": first,
                "publisher_name": names.get(first),
                "yours": first == user_id,
                "may_change": knowledge.may_change(space, user_id, first),
                "seq": row["seq"],
                "published_at": row["published_at"],
                "first_published_at": row["first_published_at"],
                "source": _source_of(row) if mine else None,
                "source_changed": changed.get(str(row["root_entry_id"])) if mine else None,
            }
        )
    return out


async def entries(
    space: Space, user_id: str, *, limit: int = 50, cursor: str | None = None
) -> tuple[list[dict[str, Any]], str | None]:
    """The knowledge base's live entries, newest publish first, as the
    caller sees them (``_views``)."""
    try:
        rows, next_cursor = await publications.live_entries(
            space.space_id, limit=limit, cursor=cursor
        )
    except ValueError:
        raise DriveError("invalid", "Invalid cursor") from None
    return await _views(space, user_id, rows), next_cursor


async def entry(space: Space, root: str, user_id: str) -> dict[str, Any]:
    """One live entry, by its id or its path (``knowledge.named``), as the
    caller sees it."""
    row = await publications.entry(space.space_id, **knowledge.named(root))
    if row is None:
        raise knowledge.not_found()
    return (await _views(space, user_id, [row]))[0]


async def published(space: Space, done: knowledge.Outcome, user_id: str) -> dict[str, Any]:
    """The entry as the publish ``done`` committed it, as the caller sees
    it: not read again, where an unpublish or another publish since would
    answer instead."""
    return (await _views(space, user_id, [done.publication]))[0]


async def published_as(
    user_id: str, source: Space | None = None, entry_id: str | None = None,
    thread_id: str | None = None,
) -> list[tuple[Space, list[dict[str, Any]]]]:
    """What a source was last published as, in each knowledge base the
    caller reaches that has it: the Drive entry ``entry_id`` of ``source``,
    or the thread ``thread_id``. Knowledge bases with none are left out."""
    bases = {s.space_id: s for s in await drive.spaces(user_id, "knowledge")}
    rows = await publications.published_as(
        list(bases),
        source_space_id=source.space_id if source is not None else None,
        source_entry_id=entry_id,
        thread_id=thread_id,
    )
    out = []
    for space_id, space in bases.items():
        theirs = [r for r in rows if r["space_id"] == space_id]
        if theirs:
            out.append((space, await _views(space, user_id, theirs)))
    return out


async def history(space: Space, root: str, user_id: str) -> list[dict[str, Any]]:
    """An entry's publishes, newest first, each with the files it left in
    the entry and the version each stood at."""
    rows = await knowledge.live_rows(space, root)
    names = await drive.names(r["publisher_id"] for r in rows)
    files = await publications.files_of(space.space_id, [r["produced"] for r in rows])
    return [
        {
            "publication_id": r["publication_id"],
            "seq": r["seq"],
            "title": r["title"],
            "summary": r["summary"],
            "note": r["note"],
            "publisher_id": r["publisher_id"],
            "publisher_name": names.get(r["publisher_id"]),
            "yours": r["publisher_id"] == user_id,
            "published_at": r["published_at"],
            "source": _source_of(r) if r["publisher_id"] == user_id else None,
            "files": sorted(
                (
                    {
                        "entry_id": entry_id,
                        "path": files.get(entry_id, {}).get("path"),
                        "seq": seq,
                        "live": bool(files.get(entry_id, {}).get("live")),
                    }
                    for entry_id, seq in r["produced"].items()
                ),
                key=lambda f: f["path"] or "",
            ),
        }
        for r in reversed(rows)
    ]
