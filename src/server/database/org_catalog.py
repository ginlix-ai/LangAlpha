"""The organization catalog's rows (migration 174): items, their versions,
maintainers, audience requests and history.

Reads take no lock. Every change goes through :func:`write_item` or
:func:`write_item_by_name`, which hold the item's row for the transaction, so
the caller's rights are rechecked against the rows the change commits with.
"""

from __future__ import annotations

from base64 import urlsafe_b64decode, urlsafe_b64encode
from collections.abc import AsyncIterator, Collection, Iterable
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.server.database.pool import get_db_connection
from src.server.database.user_skills import _LIVE_SCOPE as LIVE_SKILL_SCOPE
from src.server.database.user_skills import _PLUGIN_JOIN, _SKILL_COLUMNS_JOINED, _row_to_dict

KIND = "skill"
EVENTS_LIMIT = 100
CONSOLE_PAGE = 50

_ITEM = """
    i.item_id::text, i.org_id, i.kind, i.name, i.audience_org,
    i.audience_team_ids, i.audience_team_names, i.live_version, i.draft_version,
    i.last_version, i.created_by, i.created_at, i.updated_at
"""

_MAINTAINER = """EXISTS (
    SELECT 1 FROM org_catalog_maintainers m
     WHERE m.item_id = i.item_id AND m.user_id = %(user)s
)"""

#: Joined to ``org_catalog_items i`` for the user ``%(user)s`` in the teams
#: ``%(teams)s``, an org admin when ``%(admin)s``: whether they maintain the
#: item (``mine.maintainer``), and the version that reaches them
#: (``reach.version``, NULL for none): the draft they published while they
#: still may maintain the item, else the live version where the audience
#: includes them. A draft reaches only its publisher, so making someone a
#: maintainer puts nothing on their computer, and removing its publisher as
#: one takes it off theirs. The one statement of who gets what, for the agent
#: and for a listing.
_FOR_USER = f"""
    CROSS JOIN LATERAL (SELECT {_MAINTAINER} AS maintainer) mine
    CROSS JOIN LATERAL (
        SELECT CASE
                 WHEN (mine.maintainer OR %(admin)s) AND EXISTS (
                          SELECT 1 FROM org_catalog_versions d
                           WHERE d.item_id = i.item_id AND d.version = i.draft_version
                             AND d.publisher_id = %(user)s
                      ) THEN i.draft_version
                 WHEN i.audience_org OR i.audience_team_ids && %(teams)s::text[]
                   THEN i.live_version
               END AS version
    ) reach
"""

#: An item with what a listing shows of it, for one viewer: the live
#: version's note and date, the description of the live version, else of the
#: last one to one who may maintain the item, else of the last one that went
#: live (a version never live is its maintainers' alone), and how the item
#: stands with the viewer.
_SUMMARY = f"""
    SELECT {_ITEM},
           lv.note AS live_note, lv.published_at AS live_published_at,
           COALESCE(
               lv.description,
               CASE WHEN mine.maintainer OR %(admin)s THEN last.description END,
               (SELECT w.description FROM org_catalog_versions w
                 WHERE w.item_id = i.item_id AND w.went_live_at IS NOT NULL
                 ORDER BY w.version DESC LIMIT 1),
               ''
           ) AS description,
           last.content_hash AS last_hash,
           EXISTS (
               SELECT 1 FROM org_catalog_requests r
                WHERE r.item_id = i.item_id AND r.settled_at IS NULL
           ) AS open_request,
           mine.maintainer,
           reach.version IS NOT NULL AS reaches_me,
           reach.version IS NOT NULL AND EXISTS (
               SELECT 1 FROM user_skills
                WHERE user_skills.user_id = %(user)s AND user_skills.name = i.name
                  AND {LIVE_SKILL_SCOPE}
           ) AS shadows_own
      FROM org_catalog_items i
      {_FOR_USER}
      LEFT JOIN org_catalog_versions lv
        ON lv.item_id = i.item_id AND lv.version = i.live_version
      LEFT JOIN org_catalog_versions last
        ON last.item_id = i.item_id AND last.version = i.last_version
"""


def _seen_by(user_id: str | None, team_ids: Iterable[str], admin: bool) -> dict[str, Any]:
    return {"user": user_id, "teams": sorted(team_ids), "admin": admin, "kind": KIND}


async def list_items(
    org_id: str, *, user_id: str, team_ids: Iterable[str], admin: bool = False
) -> list[dict[str, Any]]:
    """Every item of the organization, by name, as ``user_id`` stands with it."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"{_SUMMARY} WHERE i.org_id = %(org)s AND i.kind = %(kind)s ORDER BY i.name",
            {**_seen_by(user_id, team_ids, admin), "org": org_id},
        )
        return await cur.fetchall()


async def get_item(
    item_id: str,
    *,
    user_id: str | None = None,
    team_ids: Iterable[str] = (),
    admin: bool = False,
) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"{_SUMMARY} WHERE i.item_id = %(item)s",
            {**_seen_by(user_id, team_ids, admin), "item": item_id},
        )
        return await cur.fetchone()


async def get_item_by_name(
    org_id: str,
    name: str,
    *,
    user_id: str | None = None,
    team_ids: Iterable[str] = (),
    admin: bool = False,
) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"{_SUMMARY} WHERE i.org_id = %(org)s AND i.kind = %(kind)s AND i.name = %(name)s",
            {**_seen_by(user_id, team_ids, admin), "org": org_id, "name": name},
        )
        return await cur.fetchone()


async def own_skill(user_id: str, name: str, workspace_id: str | None) -> dict[str, Any] | None:
    """One of the user's own skills as ``user_skills.get_user_skill`` reads
    it, with its inline archive (``archive_blob``, None when object storage
    keeps it) in the same read, so a concurrent upload cannot pair this
    row's hash with another's bytes."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_SKILL_COLUMNS_JOINED}, user_skills.archive_blob "
            f"FROM user_skills {_PLUGIN_JOIN} "
            "WHERE user_skills.user_id = %s AND user_skills.name = %s "
            "AND user_skills.workspace_id IS NOT DISTINCT FROM %s",
            (user_id, name, workspace_id),
        )
        return _row_to_dict(await cur.fetchone())


async def maintains_any(user_id: str, org_id: str) -> bool:
    """Whether ``user_id`` maintains at least one of the organization's
    items."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM org_catalog_maintainers m
                  JOIN org_catalog_items i ON i.item_id = m.item_id
                 WHERE m.user_id = %s AND i.org_id = %s
            )
            """,
            (user_id, org_id),
        )
        row = await cur.fetchone()
        return bool(row and row[0])


async def list_versions(item_id: str) -> list[dict[str, Any]]:
    """Every version, newest first."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT v.version, v.note, v.publisher_id, u.name AS publisher_name,
                   v.published_at, v.content_hash, v.file_count, v.archive_bytes,
                   v.description, v.source_kind, v.went_live_at
              FROM org_catalog_versions v
              LEFT JOIN users u ON u.user_id = v.publisher_id
             WHERE v.item_id = %s
             ORDER BY v.version DESC
            """,
            (item_id,),
        )
        return await cur.fetchall()


async def get_version(item_id: str, version: int, *, conn: Any = None) -> dict[str, Any] | None:
    """One version with its archive: its object key or inline bytes."""
    async with get_db_connection(conn) as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT version, content_hash, archive_key, archive_blob
              FROM org_catalog_versions WHERE item_id = %s AND version = %s
            """,
            (item_id, version),
        )
        return await cur.fetchone()


async def list_maintainers(item_id: str, *, conn: Any = None) -> list[dict[str, Any]]:
    async with get_db_connection(conn) as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT m.user_id, u.name, u.email
              FROM org_catalog_maintainers m
              LEFT JOIN users u ON u.user_id = m.user_id
             WHERE m.item_id = %s
             ORDER BY m.added_at, m.user_id
            """,
            (item_id,),
        )
        return await cur.fetchall()


async def list_open_requests(item_id: str, *, conn: Any = None) -> list[dict[str, Any]]:
    async with get_db_connection(conn) as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT r.request_id::text, r.org, r.team_ids, r.team_names, r.note,
                   r.requested_by, u.name AS requested_by_name, r.requested_at
              FROM org_catalog_requests r
              LEFT JOIN users u ON u.user_id = r.requested_by
             WHERE r.item_id = %s AND r.settled_at IS NULL
             ORDER BY r.requested_at
            """,
            (item_id,),
        )
        return await cur.fetchall()


async def request_item(request_id: str) -> str | None:
    """The item an open request asks about."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT item_id::text FROM org_catalog_requests "
            "WHERE request_id = %s AND settled_at IS NULL",
            (request_id,),
        )
        row = await cur.fetchone()
        return row[0] if row else None


async def list_events(
    item_id: str, limit: int = EVENTS_LIMIT, *, hide: Collection[str] | None = None
) -> list[dict[str, Any]]:
    """The item's history, newest first. With ``hide``, as one who may not
    maintain the item reads it: without the acts ``hide`` names or any act
    on a version that has never been live, left out before the limit."""
    where = "e.item_id = %(item)s"
    if hide is not None:
        where += """
               AND e.action <> ALL(%(hide)s::text[])
               AND (e.version IS NULL OR EXISTS (
                   SELECT 1 FROM org_catalog_versions v
                    WHERE v.item_id = e.item_id AND v.version = e.version
                      AND v.went_live_at IS NOT NULL
               ))"""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT e.action, e.actor_id, u.name AS actor_name, e.version, e.detail, e.at
              FROM org_catalog_events e
              LEFT JOIN users u ON u.user_id = e.actor_id
             WHERE {where}
             ORDER BY e.event_id DESC
             LIMIT %(limit)s
            """,
            {"item": item_id, "hide": sorted(hide or ()), "limit": limit},
        )
        return await cur.fetchall()


async def delivered_versions(
    org_id: str, user_id: str, team_ids: Iterable[str], *, admin: bool = False
) -> list[dict[str, Any]]:
    """The version of each item that reaches ``user_id``: the live one where
    the audience includes them, and in its place a draft they published
    while they may maintain the item. No archive bytes: those are read only
    when a view is built."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT i.item_id::text AS catalog_item_id, i.name, v.version AS catalog_version,
                   COALESCE(v.version = i.draft_version, false) AS catalog_draft,
                   v.description, v.content_hash, v.archive_key, v.archive_bytes,
                   v.file_count
              FROM org_catalog_items i
              {_FOR_USER}
              JOIN org_catalog_versions v ON v.item_id = i.item_id AND v.version = reach.version
             WHERE i.org_id = %(org)s AND i.kind = %(kind)s
             ORDER BY i.name
            """,
            {**_seen_by(user_id, team_ids, admin), "org": org_id},
        )
        return await cur.fetchall()


# --- the console ----------------------------------------------------------------


def decode_cursor(cursor: str | None) -> tuple[datetime, str] | None:
    """The ``(published_at, item_id)`` keyset a cursor names. Malformed
    raises, so a bad cursor is a 400 rather than the first page again."""
    if not cursor:
        return None
    try:
        raw = urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        published, _, item_id = raw.partition("|")
        stamp = datetime.fromisoformat(published)
        if stamp.tzinfo is None:
            raise ValueError("naive timestamp")
        return stamp, str(UUID(item_id))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("malformed cursor") from exc


def _encode_cursor(row: dict[str, Any]) -> str:
    raw = f"{row['published_at'].isoformat()}|{row['item_id']}"
    return urlsafe_b64encode(raw.encode()).decode().rstrip("=")


async def live_page(
    org_id: str, *, cursor: str | None = None, limit: int = CONSOLE_PAGE
) -> tuple[list[dict[str, Any]], str | None]:
    """One page of the organization's items that have a live version, newest
    live version first, with who published it; and the next page's cursor."""
    where = ["i.org_id = %(org)s", "i.kind = %(kind)s", "i.live_version IS NOT NULL"]
    params: dict[str, Any] = {"org": org_id, "kind": KIND, "limit": limit + 1}
    keyset = decode_cursor(cursor)
    if keyset is not None:
        where.append("(v.published_at, i.item_id) < (%(after_at)s, %(after_id)s)")
        params["after_at"], params["after_id"] = keyset
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT i.item_id::text, i.kind, i.name, i.updated_at, v.description,
                   i.audience_org, cardinality(i.audience_team_ids) > 0 AS audience_teams,
                   v.publisher_id, u.name AS publisher_name, v.published_at
              FROM org_catalog_items i
              JOIN org_catalog_versions v
                ON v.item_id = i.item_id AND v.version = i.live_version
              LEFT JOIN users u ON u.user_id = v.publisher_id
             WHERE {" AND ".join(where)}
             ORDER BY v.published_at DESC, i.item_id DESC
             LIMIT %(limit)s
            """,
            params,
        )
        rows = await cur.fetchall()
    more = len(rows) > limit
    rows = rows[:limit]
    return rows, _encode_cursor(rows[-1]) if more else None


# --- writes ---------------------------------------------------------------------

_UNSET: Any = object()

#: A held item's row, with whether the writer maintains it and the last
#: version's hash, which the rules of a change read.
_HELD = f"""
    SELECT {_ITEM}, {_MAINTAINER} AS maintainer,
           (SELECT v.content_hash FROM org_catalog_versions v
             WHERE v.item_id = i.item_id AND v.version = i.last_version) AS last_hash
      FROM org_catalog_items i
     WHERE i.item_id = %(held)s
"""


async def _hold(cur: Any, where: str, params: dict[str, Any]) -> dict[str, Any] | None:
    """Lock the item ``where`` picks, then read it in a statement of its own.
    Under READ COMMITTED a statement that waited for the lock still reads
    other tables as they were before the wait, so a maintainer removed
    meanwhile would count in the same statement."""
    await cur.execute(f"SELECT i.item_id FROM org_catalog_items i WHERE {where} FOR UPDATE", params)
    locked = await cur.fetchone()
    if locked is None:
        return None
    await cur.execute(_HELD, {**params, "held": locked["item_id"]})
    return await cur.fetchone()


class ItemWrite:
    """One item held for a transaction. ``item`` is its row as the
    transaction sees it, kept current by each change made here; read more
    of it on ``conn``, never on a second connection while this one holds
    the row."""

    def __init__(self, cur: Any, item: dict[str, Any], *, user_id: str | None, created: bool = False):
        self._cur = cur
        self._user_id = user_id
        self.item = item
        self.created = created

    @property
    def conn(self) -> Any:
        return self._cur.connection

    @property
    def item_id(self) -> str:
        return self.item["item_id"]

    async def _update(self, assignments: str, params: dict[str, Any]) -> None:
        await self._cur.execute(
            f"""
            UPDATE org_catalog_items i SET {assignments}, updated_at = now()
             WHERE i.item_id = %(item_id)s
            RETURNING {_ITEM}
            """,
            {**params, "item_id": self.item_id},
        )
        self.item.update(await self._cur.fetchone())

    async def add_version(
        self,
        *,
        note: str,
        publisher_id: str,
        description: str,
        content_hash: str,
        archive_key: str | None,
        archive_blob: bytes | None,
        archive_bytes: int,
        file_count: int,
        source_kind: str,
        source_workspace_id: str | None,
    ) -> int:
        """Write the next version and move ``last_version`` to it."""
        version = self.item["last_version"] + 1
        await self._cur.execute(
            """
            INSERT INTO org_catalog_versions
                (item_id, version, note, publisher_id, description, content_hash,
                 archive_key, archive_blob, archive_bytes, file_count, source_kind,
                 source_workspace_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                self.item_id, version, note, publisher_id, description, content_hash,
                archive_key, archive_blob, archive_bytes, file_count, source_kind,
                source_workspace_id,
            ),
        )
        await self._update("last_version = %(v)s", {"v": version})
        self.item["last_hash"] = content_hash
        return version

    async def set_pointers(self, *, live: Any = _UNSET, draft: Any = _UNSET) -> None:
        """Point ``live_version`` and/or ``draft_version`` (None clears). A
        version made live is marked as having gone live, the first time."""
        sets, params = [], {}
        if live is not _UNSET:
            sets.append("live_version = %(live)s")
            params["live"] = live
        if draft is not _UNSET:
            sets.append("draft_version = %(draft)s")
            params["draft"] = draft
        if sets:
            await self._update(", ".join(sets), params)
        if live is not _UNSET and live is not None:
            await self._cur.execute(
                """
                UPDATE org_catalog_versions SET went_live_at = now()
                 WHERE item_id = %s AND version = %s AND went_live_at IS NULL
                """,
                (self.item_id, live),
            )

    async def set_audience(
        self, *, org: bool, team_ids: list[str], team_names: dict[str, str]
    ) -> None:
        await self._update(
            "audience_org = %(org)s, audience_team_ids = %(ids)s, audience_team_names = %(names)s",
            {"org": org, "ids": team_ids, "names": Jsonb(team_names)},
        )

    async def add_maintainer(self, user_id: str, added_by: str) -> bool:
        await self._cur.execute(
            """
            INSERT INTO org_catalog_maintainers (item_id, user_id, added_by)
            VALUES (%s, %s, %s) ON CONFLICT DO NOTHING
            """,
            (self.item_id, user_id, added_by),
        )
        if user_id == self._user_id:
            self.item["maintainer"] = True
        return self._cur.rowcount > 0

    async def remove_maintainer(self, user_id: str) -> bool:
        await self._cur.execute(
            "DELETE FROM org_catalog_maintainers WHERE item_id = %s AND user_id = %s",
            (self.item_id, user_id),
        )
        if user_id == self._user_id:
            self.item["maintainer"] = False
        return self._cur.rowcount > 0

    async def add_request(
        self, *, org: bool, team_ids: list[str], team_names: dict[str, str], note: str,
        requested_by: str,
    ) -> str:
        await self._cur.execute(
            """
            INSERT INTO org_catalog_requests
                (item_id, org, team_ids, team_names, note, requested_by)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING request_id::text
            """,
            (self.item_id, org, team_ids, Jsonb(team_names), note, requested_by),
        )
        return (await self._cur.fetchone())["request_id"]

    async def settle_request(self, request_id: str, by: str) -> bool:
        await self._cur.execute(
            """
            UPDATE org_catalog_requests SET settled_at = now(), settled_by = %s
             WHERE request_id = %s AND item_id = %s AND settled_at IS NULL
            """,
            (by, request_id, self.item_id),
        )
        return self._cur.rowcount > 0

    async def settle_covered(self, by: str) -> list[str]:
        """Settle every open request the item's audience now covers: the
        whole organization covers any request."""
        await self._cur.execute(
            """
            UPDATE org_catalog_requests r SET settled_at = now(), settled_by = %(by)s
              FROM org_catalog_items i
             WHERE r.item_id = i.item_id AND i.item_id = %(item_id)s
               AND r.settled_at IS NULL
               AND (i.audience_org OR (NOT r.org AND r.team_ids <@ i.audience_team_ids))
            RETURNING r.request_id::text
            """,
            {"by": by, "item_id": self.item_id},
        )
        return [row["request_id"] for row in await self._cur.fetchall()]

    async def event(
        self,
        action: str,
        actor_id: str,
        *,
        version: int | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        await self._cur.execute(
            """
            INSERT INTO org_catalog_events (item_id, org_id, action, actor_id, version, detail)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (self.item_id, self.item["org_id"], action, actor_id, version, Jsonb(detail or {})),
        )


@asynccontextmanager
async def write_item(
    item_id: str, org_id: str, *, user_id: str | None = None
) -> AsyncIterator[ItemWrite | None]:
    """Hold one of the organization's items for a transaction, read as
    ``user_id`` stands with it; None when it has no such item. The
    transaction commits when the block exits cleanly."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            row = await _hold(
                cur, "i.item_id = %(item)s AND i.org_id = %(org)s",
                {"item": item_id, "org": org_id, "user": user_id},
            )
            yield ItemWrite(cur, row, user_id=user_id) if row is not None else None


@asynccontextmanager
async def write_item_by_name(
    org_id: str, name: str, user_id: str, *, create: bool
) -> AsyncIterator[ItemWrite | None]:
    """Hold the organization's item named ``name``, creating it (empty, with
    no version) when ``create`` and there is none; ``created`` says so. None
    when there is none and nothing may create it."""
    params = {"org": org_id, "kind": KIND, "name": name, "user": user_id}
    where = "i.org_id = %(org)s AND i.kind = %(kind)s AND i.name = %(name)s"
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            row = await _hold(cur, where, params)
            created = False
            if row is None and create:
                await cur.execute(
                    f"""
                    INSERT INTO org_catalog_items AS i (org_id, kind, name, created_by)
                    VALUES (%(org)s, %(kind)s, %(name)s, %(user)s)
                    ON CONFLICT (org_id, kind, name) DO NOTHING
                    RETURNING {_ITEM}, false AS maintainer, NULL::text AS last_hash
                    """,
                    params,
                )
                row = await cur.fetchone()
                created = row is not None
                if row is None:
                    # Another publish created it first; take it as it committed.
                    row = await _hold(cur, where, params)
            if row is None:
                yield None
            else:
                yield ItemWrite(cur, row, user_id=user_id, created=created)
