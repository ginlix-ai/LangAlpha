"""Published versions: cut under the record's row lock, served by sequence."""

from __future__ import annotations

import posixpath
from collections.abc import AsyncIterator, Collection, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from psycopg.rows import dict_row

from src.server.database.artifacts.records import (
    ARTIFACT_COLUMNS,
    LINK_RECORDS,
    OWNER_SQL,
    Artifact,
    SharingChanged,
    Shown,
    artifact_from_row,
    clip_title,
    kept_paths,
    lock_owned,
)
from src.server.database.pool import get_db_connection

#: Who cut a version: the owner's publish or Update, the end of a turn for a
#: shared artifact kept updated or a kept one (and the keep itself), or the
#: first view of a link shared before versions existed.
Origin = Literal["owner", "keep_updated", "legacy"]

#: Versions kept updated that an artifact keeps; a rebuilt report cuts one at
#: every turn's end, and each holds a full copy of its files.
KEEP_UPDATED_VERSIONS = 10


@dataclass(frozen=True)
class Version:
    seq: int
    entry_path: str
    origin: Origin
    #: The entry document's ``<title>`` when cut.
    title: str | None
    #: The owner's note on Publish or Update.
    label: str | None
    byte_len: int
    published_at: datetime
    #: How many folders above its files a Drive version's paths leave out
    #: (``_names``), for what the document names from the Drive's top.
    folders_dropped: int = 0


@dataclass(frozen=True)
class VersionFile:
    """One file of a version as publishing hands it over."""

    #: Workspace-relative, or for a Drive file where it is in its space
    #: (``_cut`` names it for visitors).
    path: str
    sha256: str
    byte_len: int
    content_type: str
    #: The bytes, or None when the blob ``sha256`` names holds them, which
    #: must be stored and registered before the version is cut.
    content: bytes | None
    #: The Drive file it was read from and its ``changed_seq`` then; None for a
    #: workspace's.
    entry_id: str | None = None
    entry_seq: int | None = None


@dataclass(frozen=True)
class StoredVersionFile:
    #: The blob's namespace.
    user_id: str
    sha256: str
    byte_len: int
    content_type: str
    content: bytes | None
    #: Whose the record is (``records.OWNER_SQL``), read with a visitor's file
    #: only: their policy decides whether it opens.
    owner_id: str | None = None
    #: The one team a members' link opens to, read as ``owner_id`` is.
    team_id: str | None = None
    #: The link is a Drive file's, which opens only while the Drive is on.
    drive: bool = False


class VersionMoved(Exception):
    """A version was cut, or the file moved, while the record's files were
    read."""


class FileReplaced(Exception):
    """A shared Drive version's file has another in its place: only the page
    was moved, or a file was put where one was. Nobody reviewed it."""


class LeftOutChanged(Exception):
    """The owner took a file off the list, or put one back, while the record's
    files were read."""


@dataclass(frozen=True)
class PublishResult:
    artifact: Artifact
    #: The latest version after the call; 0 when there is none. An owner's
    #: publish also shares it.
    seq: int
    #: Whether this call made a new version.
    cut: bool
    #: Whether this call shared a record that was not shared.
    shared_now: bool
    #: Whether anything another view shows moved: a version, the sharing, or
    #: the setting alone, which a publish of the same files can still change.
    changed: bool = False


#: What other views show of a record, so a write that moves none of it is
#: news to nobody.
_SHOWN = ("latest_seq", "shared_seq", "shared_at", "keep_updated", "kept")


@dataclass(frozen=True)
class ReadBasis:
    """What a read of the record's files was based on, checked under the row
    lock before its version lands. A share or unshare since (``revision``)
    changes what the cut may give visitors, and must not be undone by the
    write it overtook; a version cut since is newer than these bytes; a file
    left out or put back since was walked by the old choice. The left-out list
    is compared rather than moving ``revision``, since visitors' grants are
    minted at that."""

    revision: int
    latest_seq: int
    left_out: frozenset[str]
    #: Where the file was, which only a Drive file's rename or move changes.
    path: str | None = None

    @classmethod
    def of(cls, artifact: Artifact) -> ReadBasis:
        return cls(
            artifact.revision,
            artifact.latest_seq,
            frozenset(artifact.left_out_files),
            artifact.path,
        )

    def check(self, locked: Artifact) -> None:
        if locked.revision != self.revision:
            raise SharingChanged
        if frozenset(locked.left_out_files) != self.left_out:
            raise LeftOutChanged
        if locked.latest_seq != self.latest_seq or self.path not in (None, locked.path):
            raise VersionMoved


def visitors_follow_turn(
    locked: Artifact,
    paths: Iterable[str],
    left_out: Iterable[str] = (),
) -> bool:
    """Whether a turn's cut of ``paths`` moves visitors to it.

    Only a shared link kept updated, and only to a version of the list someone
    reviewed (``files``): no path off it, so visitors never get one nobody
    reviewed, and none of it missing but what the owner left out (``left_out``
    is what the read left out for that choice, which takes a file's other
    paths with it). The same rule whether the read walked the page or read the
    list, so a file left out after the publish never strands visitors."""
    if not (locked.shared and locked.keep_updated):
        return False
    reviewed, cut = set(locked.files or ()), set(paths)
    return cut <= reviewed and reviewed - cut <= {*locked.left_out_files, *left_out}


@asynccontextmanager
async def _locked(user_id: str, artifact_id: str) -> AsyncIterator[tuple[Any, Artifact]]:
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                yield cur, await lock_owned(
                    cur, user_id=user_id, artifact_id=artifact_id
                )


@dataclass(frozen=True)
class HeldFile:
    """What a version holds at a path: the bytes, and for a Drive link which of
    the space's files they are, since another in its place, its bytes the same
    today, is not the one reviewed."""

    sha256: str
    entry_id: str | None = None
    #: That file's ``changed_seq`` when it was read, which is no part of what
    #: the version is.
    entry_seq: int | None = field(default=None, compare=False)


async def _held(cur, artifact_id: str, seq: int) -> dict[str, HeldFile]:
    await cur.execute(
        """
        SELECT path, sha256, drive_entry_id::text AS entry_id, drive_seq
          FROM artifact_version_files
         WHERE artifact_id = %s AND seq = %s
        """,
        (artifact_id, seq),
    )
    return {
        r["path"]: HeldFile(r["sha256"], r["entry_id"], r["drive_seq"])
        for r in await cur.fetchall()
    }


def _refuse_overtaken(
    locked: Artifact,
    latest: dict[str, HeldFile],
    files: list[VersionFile],
    secrets_of: Collection[str],
) -> None:
    """Refuse (``VersionMoved``) a Drive read that another overtook and found
    nothing to cut, which moves neither ``revision`` nor ``latest_seq``: one of
    the files as they were before, or sealed before a publisher whose secrets
    the link keeps out was known."""
    seen = {h.entry_id: h.entry_seq for h in latest.values()}
    older = any((seen.get(f.entry_id) or 0) > (f.entry_seq or 0) for f in files)
    if older or not set(locked.secrets_of) <= set(secrets_of):
        raise VersionMoved


def _names(artifact: Artifact, paths: list[str]) -> dict[str, str]:
    """What a version calls each of ``paths``. A Drive link's drop the folders
    all of them are in: whoever opens the link sees its files' paths, and the
    folders an owner keeps them in are not theirs to see."""
    if artifact.space_id is None:
        return {p: p for p in paths}
    shared = posixpath.commonprefix([p.split("/")[:-1] for p in paths])
    return {p: "/".join(p.split("/")[len(shared) :]) for p in paths}


def _distinct(files: list[VersionFile]) -> None:
    paths = [f.path for f in files]
    if len(set(paths)) != len(paths):
        raise ValueError("a version names each file once")


async def publish_version(
    *,
    user_id: str,
    artifact_id: str,
    read: ReadBasis,
    shown: Shown,
    files: list[VersionFile],
    title: str | None,
    label: str | None,
    keep_updated: bool | None,
    loaded_files: list[str],
    left_out_files: list[str],
    secrets_of: Collection[str] = (),
) -> PublishResult:
    """The owner's Publish or Update: share the record at a version of
    ``files``, the list the owner reviewed, to whom ``shown`` says. Visitors
    move even with no cut, as the latest may be a version kept for the owner
    alone. What the page loaded and what the owner left out are replaced in the
    same write."""
    _distinct(files)
    async with _locked(user_id, artifact_id) as (cur, locked):
        read.check(locked)
        shown.check(locked)
        return await _cut(
            cur,
            locked,
            files,
            user_id=user_id,
            origin="owner",
            title=title,
            label=label,
            to_visitors=True,
            share=True,
            secrets_of=secrets_of,
            also=(
                "keep_updated = COALESCE(%(keep_updated)s, l.keep_updated), "
                "loaded_files = %(loaded_files)s::text[], "
                "left_out_files = %(left_out_files)s::text[]"
            ),
            params={
                "keep_updated": keep_updated,
                "loaded_files": kept_paths(locked, loaded_files),
                "left_out_files": kept_paths(locked, left_out_files),
            },
        )


async def keep_version(
    *,
    user_id: str,
    artifact_id: str,
    read: ReadBasis,
    files: list[VersionFile],
    title: str | None,
    loaded_files: list[str],
) -> PublishResult:
    """The owner keeping a record: kept in the write that cuts its version, so
    a read that failed leaves it as it was, never kept with no version to
    show. Visitors stay where they are. What the page loaded is replaced, as
    a publish replaces it. Every keep restamps ``kept_at``, since a pin keeps
    the page before it lists it, and the release of a record kept off the
    list (``records.release_unlisted``) waits on the stamp."""
    _distinct(files)
    async with _locked(user_id, artifact_id) as (cur, locked):
        read.check(locked)
        return await _cut(
            cur,
            locked,
            files,
            user_id=user_id,
            origin="keep_updated",
            title=title,
            to_visitors=False,
            also=(
                "kept_at = NOW(), "
                "loaded_files = %(loaded_files)s::text[]"
            ),
            params={"loaded_files": loaded_files},
        )


async def turn_version(
    *,
    user_id: str,
    artifact_id: str,
    read: ReadBasis,
    files: list[VersionFile],
    title: str | None,
    left_out: Sequence[str] = (),
    secrets_of: Collection[str] = (),
) -> PublishResult:
    """The cut at a turn's end of a record that still follows turns
    (``Artifact.follows_turns``); nothing when it stopped. Visitors move as
    ``visitors_follow_turn`` says, which ``left_out`` (what the read left out
    for the owner's choice) feeds. A Drive link's files must be the very ones
    of the version visitors have (``FileReplaced``)."""
    _distinct(files)
    async with _locked(user_id, artifact_id) as (cur, locked):
        if not locked.follows_turns:
            return PublishResult(locked, locked.latest_seq, False, False)
        read.check(locked)
        if locked.space_id is not None:
            held = await _held(cur, artifact_id, locked.shared_seq)
            if not {f.entry_id for f in files} <= {h.entry_id for h in held.values()}:
                raise FileReplaced
        return await _cut(
            cur,
            locked,
            files,
            user_id=user_id,
            origin="keep_updated",
            title=title,
            to_visitors=visitors_follow_turn(locked, (f.path for f in files), left_out),
            secrets_of=secrets_of,
        )


async def legacy_version(
    *,
    user_id: str,
    artifact_id: str,
    read: ReadBasis,
    files: list[VersionFile],
    title: str | None,
) -> PublishResult:
    """The first shared version of a link shared before versions, from its
    frozen list; nothing once it has one, so of two workers snapshotting one
    link only the first cuts it. A link with no version was live until now,
    whichever build shared it, so it is left following the file rather than
    frozen at the first view."""
    _distinct(files)
    async with _locked(user_id, artifact_id) as (cur, locked):
        if not (locked.shared and locked.shared_seq == 0):
            return PublishResult(locked, locked.latest_seq, False, False)
        read.check(locked)
        return await _cut(
            cur,
            locked,
            files,
            user_id=user_id,
            origin="legacy",
            title=title,
            to_visitors=True,
            also="keep_updated = TRUE",
        )


async def _cut(
    cur,
    locked: Artifact,
    files: list[VersionFile],
    *,
    user_id: str,
    origin: Origin,
    title: str | None,
    to_visitors: bool,
    share: bool = False,
    label: str | None = None,
    secrets_of: Collection[str] = (),
    also: str = "",
    params: dict[str, Any] | None = None,
) -> PublishResult:
    """Cut the next version from ``files`` unless it would equal the latest
    (the same names over the same bytes, for a Drive link of the same files),
    prune, and move the record's pointers, in the caller's transaction under
    its row lock.

    ``latest_seq`` moves on every cut; ``shared_seq`` and ``files``, what
    visitors see and may fetch, move together, only ``to_visitors``, which also
    clears a legacy refusal. ``share`` shares the record; ``also`` is the
    caller's own assignments, bound from ``params``."""
    artifact_id = locked.artifact_id
    paths = [f.path for f in files]
    if locked.path not in paths:
        raise ValueError("a version holds its entry file")
    names = _names(locked, paths)
    latest = (
        await _held(cur, artifact_id, locked.latest_seq) if locked.latest_seq else None
    )
    if locked.space_id is not None:
        _refuse_overtaken(locked, latest or {}, files, secrets_of)
    cut = latest != {names[f.path]: HeldFile(f.sha256, f.entry_id) for f in files}
    seq = locked.latest_seq + 1 if cut else locked.latest_seq
    shared_seq = seq if to_visitors else locked.shared_seq
    if cut:
        await cur.execute(
            """
            INSERT INTO artifact_versions
                (artifact_id, seq, entry_path, origin, title, label, byte_len,
                 folders_dropped)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                artifact_id,
                seq,
                names[locked.path],
                origin,
                clip_title(title),
                label,
                sum(f.byte_len for f in files),
                locked.path.count("/") - names[locked.path].count("/"),
            ),
        )
        await cur.executemany(
            """
            INSERT INTO artifact_version_files
                (artifact_id, seq, path, user_id, sha256, byte_len,
                 content_type, content, drive_entry_id, drive_seq)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (
                    artifact_id,
                    seq,
                    names[f.path],
                    user_id,
                    f.sha256,
                    f.byte_len,
                    f.content_type,
                    f.content,
                    f.entry_id,
                    f.entry_seq,
                )
                for f in files
            ],
        )
        await _prune_kept_updated(
            cur, artifact_id=artifact_id, latest=seq, shared=shared_seq
        )
    elif locked.space_id is not None:
        # The same version, read of its files as they are now: not behind them.
        await cur.executemany(
            """
            UPDATE artifact_version_files SET drive_seq = %s
             WHERE artifact_id = %s AND seq = %s AND drive_entry_id = %s
            """,
            [(f.entry_seq, artifact_id, seq, f.entry_id) for f in files],
        )
    sets = ["latest_seq = %(seq)s", "shared_seq = %(shared_seq)s"]
    if to_visitors:
        sets += ["files = %(files)s::text[]", "legacy_refused = NULL"]
    if share:
        # Old values on the right: the revision moves only when this shares.
        sets += [
            "shared_at = COALESCE(l.shared_at, NOW())",
            "revision = l.revision + CASE WHEN l.shared_at IS NULL THEN 1 ELSE 0 END",
        ]
    if secrets_of:
        sets.append(
            "secrets_of = ARRAY(SELECT DISTINCT unnest(l.secrets_of || %(secrets_of)s::text[]) ORDER BY 1)"
        )
    if also:
        sets.append(also)
    await cur.execute(
        f"""
        UPDATE share_links l
           SET {", ".join(sets)}
         WHERE l.artifact_id = %(artifact_id)s
        RETURNING {ARTIFACT_COLUMNS}
        """,
        {
            **(params or {}),
            "seq": seq,
            "shared_seq": shared_seq,
            "files": sorted(kept_paths(locked, paths)),
            "secrets_of": list(secrets_of),
            "artifact_id": artifact_id,
        },
    )
    updated = artifact_from_row(await cur.fetchone())
    changed = any(getattr(locked, f) != getattr(updated, f) for f in _SHOWN)
    return PublishResult(updated, seq, cut, share and not locked.shared, changed)


async def _prune_kept_updated(
    cur, *, artifact_id: str, latest: int, shared: int
) -> None:
    """Delete the versions kept updated past the newest ones kept, but never
    the latest or the shared one. Their files go with them (``ON DELETE
    CASCADE``), and a blob no other row names is the blob sweep's
    (``blob_keys.REFERENCED_SQL``)."""
    await cur.execute(
        """
        DELETE FROM artifact_versions v
         WHERE v.artifact_id = %(artifact_id)s
           AND v.origin = 'keep_updated'
           AND v.seq NOT IN (%(latest)s, %(shared)s)
           AND v.seq < (
               SELECT MIN(k.seq) FROM (
                   SELECT seq FROM artifact_versions
                    WHERE artifact_id = %(artifact_id)s AND origin = 'keep_updated'
                    ORDER BY seq DESC
                    LIMIT %(keep)s
               ) k
           )
        """,
        {
            "artifact_id": artifact_id,
            "latest": latest,
            "shared": shared,
            "keep": KEEP_UPDATED_VERSIONS,
        },
    )


async def refuse_legacy(*, artifact_id: str, code: str) -> Artifact | None:
    """Remember that a link shared before versions is past the caps, so its
    visitors stop asking for a first version. The record when this call set
    it; None when it was set already, or the link has a shared version or is
    not shared any more."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE share_links l
                   SET legacy_refused = %s
                 WHERE l.artifact_id = %s AND l.kind = 'file'
                   AND l.shared_at IS NOT NULL AND l.shared_seq = 0
                   AND l.legacy_refused IS NULL
                RETURNING {ARTIFACT_COLUMNS}
                """,
                (code, artifact_id),
            )
            return artifact_from_row(await cur.fetchone())


_VERSION_COLUMNS = """
    v.seq, v.entry_path, v.origin, v.title, v.label, v.byte_len, v.published_at,
    v.folders_dropped
"""


async def list_versions(artifact_id: str) -> list[Version]:
    """Every version of an artifact, newest first."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_VERSION_COLUMNS} FROM artifact_versions v
                 WHERE v.artifact_id = %s
                 ORDER BY v.seq DESC
                """,
                (artifact_id,),
            )
            return [Version(**row) for row in await cur.fetchall()]


async def get_version(artifact_id: str, seq: int) -> Version | None:
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_VERSION_COLUMNS} FROM artifact_versions v
                 WHERE v.artifact_id = %s AND v.seq = %s
                """,
                (artifact_id, seq),
            )
            row = await cur.fetchone()
    return Version(**row) if row else None


async def get_held_files(artifact_id: str, seq: int) -> dict[str, HeldFile]:
    """A version's files by path: what a change check compares."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            return await _held(cur, artifact_id, seq)


async def carried_now(artifact_id: str, seq: int) -> dict[str, int | None]:
    """The Drive files version ``seq`` carries, by entry id, and the
    ``changed_seq`` each is at now (None for one deleted for good)."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT f.drive_entry_id::text AS entry_id, e.changed_seq
                  FROM artifact_version_files f
                  LEFT JOIN drive_entries e ON e.entry_id = f.drive_entry_id
                 WHERE f.artifact_id = %s AND f.seq = %s AND f.drive_entry_id IS NOT NULL
                """,
                (artifact_id, seq),
            )
            return {r["entry_id"]: r["changed_seq"] for r in await cur.fetchall()}


async def looked_at(artifact: Artifact, carried: dict[str, int | None]) -> None:
    """Record that the shared version's files, as ``carried`` found them, make
    no version, so the link is not behind (``records.BEHIND``) until one of
    them changes again. Not for a page moved since ``artifact`` was read: its
    files were looked for where they no longer are."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            await cur.executemany(
                """
                UPDATE artifact_version_files SET drive_seq = GREATEST(drive_seq, %s)
                 WHERE artifact_id = %s AND seq = %s AND drive_entry_id = %s
                   AND EXISTS (SELECT 1 FROM drive_entries WHERE entry_id = %s AND path = %s)
                """,
                [
                    (at, artifact.artifact_id, artifact.shared_seq, e, artifact.entry_id, artifact.path)
                    for e, at in carried.items()
                    if at is not None
                ],
            )


def _stored_file(row: dict[str, Any] | None) -> StoredVersionFile | None:
    if row is None:
        return None
    content = row["content"]
    return StoredVersionFile(
        user_id=row["user_id"],
        sha256=row["sha256"],
        byte_len=row["byte_len"],
        content_type=row["content_type"],
        content=bytes(content) if content is not None else None,
        owner_id=row.get("owner_id"),
        team_id=row.get("team_id"),
        drive=row.get("drive", False),
    )


async def get_version_file(
    artifact_id: str, seq: int, path: str
) -> StoredVersionFile | None:
    """A file of any version, for the owner's grant, which a deleted workspace
    ends however long it has left."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT f.user_id, f.sha256, f.byte_len, f.content_type, f.content
                  FROM artifact_version_files f
                  JOIN share_links l ON l.artifact_id = f.artifact_id
                  JOIN workspaces w
                    ON w.workspace_id = l.workspace_id AND w.status <> 'deleted'
                 WHERE f.artifact_id = %s AND f.seq = %s AND f.path = %s
                """,
                (artifact_id, seq, path),
            )
            return _stored_file(await cur.fetchone())


async def shared_version_files(artifact: Artifact) -> dict[str, StoredVersionFile]:
    """Every file of the version visitors of ``artifact``'s link see, by path;
    none once the link was stopped, or opened to others, since it was read, or
    its file was deleted. Whether the caller may open the link is theirs to
    judge."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT f.path, f.user_id, f.sha256, f.byte_len, f.content_type, f.content
                  FROM share_links l
                  JOIN artifact_version_files f
                    ON f.artifact_id = l.artifact_id AND f.seq = l.shared_seq
                 WHERE l.artifact_id = %s AND {LINK_RECORDS} AND {OWNER_SQL} IS NOT NULL
                   AND l.shared_at IS NOT NULL AND l.revision = %s AND l.shared_seq = %s
                   AND l.audience IS NOT DISTINCT FROM %s::text
                   AND l.audience_team_id IS NOT DISTINCT FROM %s::text
                """,
                (
                    artifact.artifact_id, artifact.revision, artifact.shared_seq,
                    artifact.audience, artifact.audience_team_id,
                ),
            )
            return {row["path"]: _stored_file(row) for row in await cur.fetchall()}


async def get_shared_version_file(
    *, code: str, artifact_id: str, revision: int, seq: int, path: str,
    members: bool = False,
) -> StoredVersionFile | None:
    """A file of version ``seq``, if the link ``code`` still opens it to anyone,
    or with ``members``, to the members of its owner's organization or the one
    team its ``team_id`` names (whether the viewer is one is the caller's to
    judge).

    One statement, so the answer is one snapshot: the link is the artifact's,
    shared, at the revision the visitor's grant was minted at (an unshare
    moves it, and so does sharing again after one), its workspace or Drive
    file is not deleted, and ``seq`` is still the shared one (``shared_seq``, never a
    newer version kept for the owner alone). A new shared version therefore
    retires the one before it for every visitor at once. None for any of it,
    which the caller answers with the same 404 as a missing file.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT f.user_id, f.sha256, f.byte_len, f.content_type, f.content,
                       {OWNER_SQL} AS owner_id, l.audience_team_id AS team_id,
                       l.kind = 'drive_link' AS drive
                  FROM share_links l
                  JOIN artifact_version_files f
                    ON f.artifact_id = l.artifact_id AND f.seq = l.shared_seq
                 WHERE l.code = %(code)s
                   AND {LINK_RECORDS}
                   AND {OWNER_SQL} IS NOT NULL
                   AND l.artifact_id = %(artifact_id)s
                   AND l.shared_at IS NOT NULL
                   AND l.revision = %(revision)s
                   AND l.shared_seq = %(seq)s
                   AND f.path = %(path)s
                   AND l.audience IS NOT DISTINCT FROM %(audience)s::text
                """,
                {
                    "code": code,
                    "artifact_id": artifact_id,
                    "revision": revision,
                    "seq": seq,
                    "path": path,
                    "audience": "organization" if members else None,
                },
            )
            return _stored_file(await cur.fetchone())
