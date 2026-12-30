"""The files others share with a person by link (migration 186): what may be on
their list, and what they opened or took off it.

A file shared with a team is listed to its members with no row of theirs; one
shared more widely is listed once they opened it. Whether each still opens for
them is the service's to judge (``services/shared_with_me``): these rows say
nothing about access.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime

from psycopg.rows import dict_row

from src.server.database.artifacts.records import LINK_RECORDS, OWNER_SQL
from src.server.database.pool import get_db_connection


@dataclass(frozen=True)
class SharedFile:
    code: str
    #: The published file's name.
    name: str
    #: Whose the file is (``records.OWNER_SQL``): a person, a shared
    #: workspace's holder or a Drive space's owner.
    owner_id: str
    #: None for a Drive file's.
    workspace_id: str | None
    #: ``organization`` for members alone; None opens it to anyone.
    audience: str | None
    audience_team_id: str | None
    #: When the version its visitors see was published.
    updated_at: datetime
    #: When the person last opened it; None for one a team was given that they have not.
    opened_at: datetime | None


async def candidates(
    user_id: str,
    *,
    team_ids: Collection[str],
    reached_spaces: Collection[str],
    after: SharedFile | None = None,
    limit: int,
) -> list[SharedFile]:
    """The shared files that may be on ``user_id``'s list, the last published
    first, from the one past ``after``: those they opened, and those shared
    with one of ``team_ids``. Left out: what they removed, their own, and the
    files of the Drive spaces they reach themselves (``reached_spaces``),
    which are in their Drive already."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH listed AS (
                SELECT code FROM shared_with_me WHERE user_id = %(user)s AND removed_at IS NULL
                UNION
                SELECT code FROM share_links
                 WHERE audience_team_id = ANY(%(teams)s) AND shared_at IS NOT NULL
            )
            SELECT * FROM (
                SELECT l.code, v.entry_path, {OWNER_SQL} AS owner_id,
                       l.workspace_id::text AS workspace_id, l.audience, l.audience_team_id,
                       v.published_at AS updated_at, m.opened_at
                  FROM listed
                  JOIN share_links l ON l.code = listed.code
                  JOIN artifact_versions v
                    ON v.artifact_id = l.artifact_id AND v.seq = l.shared_seq
                  LEFT JOIN shared_with_me m ON m.code = l.code AND m.user_id = %(user)s
                  LEFT JOIN drive_entries e ON l.kind = 'drive_link' AND e.entry_id = l.drive_entry_id
                 WHERE {LINK_RECORDS} AND l.shared_at IS NOT NULL AND m.removed_at IS NULL
                   AND (e.space_id IS NULL OR e.space_id <> ALL(%(spaces)s::uuid[]))
            ) found
             WHERE owner_id IS NOT NULL AND owner_id <> %(user)s
               AND (%(at)s::timestamptz IS NULL OR updated_at < %(at)s
                    OR (updated_at = %(at)s AND code > %(code)s))
             ORDER BY updated_at DESC, code
             LIMIT %(limit)s
            """,
            {
                "user": user_id,
                "teams": list(team_ids),
                "spaces": list(reached_spaces),
                "at": after.updated_at if after else None,
                "code": after.code if after else None,
                "limit": limit,
            },
        )
        return [
            SharedFile(name=row.pop("entry_path").rsplit("/", 1)[-1], **row)
            for row in await cur.fetchall()
        ]


async def opened(user_id: str, code: str) -> None:
    """The person opened the link: on their list, back on it if they had removed it."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO shared_with_me (user_id, code, opened_at) VALUES (%s, %s, now())
            ON CONFLICT (user_id, code) DO UPDATE SET opened_at = now(), removed_at = NULL
            """,
            (user_id, code),
        )


async def removed(user_id: str, code: str) -> None:
    """Take a link off the person's list; nothing for a code that names none."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO shared_with_me (user_id, code, removed_at)
            SELECT %s, code, now() FROM share_links WHERE code = %s
            ON CONFLICT (user_id, code) DO UPDATE SET removed_at = now()
            """,
            (user_id, code),
        )
