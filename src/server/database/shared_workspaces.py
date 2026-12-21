"""Shared workspaces and their members (migration 141).

``shared_workspaces`` names a shared workspace's holder (the ``users`` row
that owns its workspace and computer), its organization, its teams
(migration 175) and whether members' own context reaches it
(migration 149); ``shared_workspace_members`` lists its people. Every
read here is keyed by a workspace or a holder, so a personal workspace never
reaches one.

Who reaches a shared workspace is one rule, :func:`reach_sql` for lists and
:func:`reaches` for one workspace: listed on it, or it is open to everyone in
its organization, or it names a team the person is in. Membership of the
organization itself, and its feature, are the caller's to check first.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from collections.abc import Collection
from typing import Any, Literal, Optional

from psycopg.rows import dict_row, tuple_row

from src.server.database.pool import get_db_connection
from src.server.utils.pg_sanitize import normalize_uuid

#: A holder's ``users.user_id`` starts with this; no person's does.
HOLDER_PREFIX = "shared-"
#: ``users.auth_provider`` on a holder's row, for a person reading the table.
HOLDER_AUTH_PROVIDER = "shared_workspace"


def is_holder(user_id: object) -> bool:
    return isinstance(user_id, str) and user_id.startswith(HOLDER_PREFIX)


class HolderNotAPerson(RuntimeError):
    """A path treated a holder as a person: asked the auth service about it,
    tried to act as it, or recorded a run against it. A bug at the call site,
    raised rather than sent."""


def refuse_holder(user_id: object, where: str) -> None:
    if is_holder(user_id):
        raise HolderNotAPerson(f"{where}: {user_id} is a shared workspace's holder")


def new_holder_id() -> str:
    return f"{HOLDER_PREFIX}{uuid.uuid4()}"

Role = Literal["manager", "member"]
#: Who may share the workspace's work outside it (migration 144).
ShareOut = Literal["managers", "members", "none"]
#: Who may make bots in the workspace (migration 190): anyone it reaches, or
#: its managers alone.
BotMakers = Literal["members", "managers"]


@dataclass(frozen=True)
class SharedRow:
    workspace_id: str
    holder_id: str
    org_id: str
    everyone: bool
    created_by: str
    share_out: ShareOut
    team_ids: tuple[str, ...] = ()
    #: Members' own context follows the organization's grant here; false
    #: when its managers turned it off for it (migration 149).
    member_context: bool = True
    has_drive: bool = False
    access_revision: int = 0
    #: Members may bring their bots here; while false no seat on it counts
    #: (``services/bots/seats.py``, migration 179).
    member_bots: bool = True
    #: Who may make the workspace's own bots (migration 190).
    bot_makers: BotMakers = "members"
    #: The workspace's bots answer calls from other workspaces' group chats
    #: (migration 190); off by default (``services/bots/shared_calls.py``).
    bot_outside_calls: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "team_ids", tuple(self.team_ids))


#: :class:`SharedRow`'s columns, in its order.
SHARED_COLS = """
    s.workspace_id::text AS workspace_id, s.holder_id, s.org_id, s.everyone,
    s.created_by, s.share_out,
    ARRAY(SELECT t.team_id FROM shared_workspace_teams t
           WHERE t.workspace_id = s.workspace_id ORDER BY t.position) AS team_ids,
    s.member_context,
    EXISTS (SELECT 1 FROM shared_workspace_drive g WHERE g.workspace_id = s.workspace_id) AS has_drive,
    s.access_revision, s.member_bots, s.bot_makers, s.bot_outside_calls
"""


def reaches(row: SharedRow, role: Optional[Role], team_ids: Collection[str]) -> bool:
    """Whether someone in ``row``'s organization, listed on it with ``role``
    (None when not listed) and in the teams ``team_ids``, reaches it."""
    return role is not None or row.everyone or any(t in team_ids for t in row.team_ids)


def reach_sql(shared: str, listed: str, teams: Optional[str]) -> str:
    """:func:`reaches` in SQL, for ``shared`` (an alias of
    ``shared_workspaces``): ``listed`` is SQL true when the person is listed
    on it, ``teams`` a placeholder binding their team ids, or None when they
    are in no team, which leaves the clause out so a person in none reads
    exactly what they read before teams existed."""
    team = (
        f" OR EXISTS (SELECT 1 FROM shared_workspace_teams t"
        f" WHERE t.workspace_id = {shared}.workspace_id AND t.team_id = ANY({teams}::text[]))"
    ) if teams else ""
    return f"({listed} OR {shared}.everyone{team})"


async def lock_reach(
    conn, holder_id: str, user_id: str, org_id: str, team_ids: Collection[str]
) -> bool:
    """:func:`reaches`, read on ``conn``'s transaction: whether ``user_id``,
    in ``org_id`` and the teams ``team_ids`` (read before the transaction),
    reaches the workspace of ``holder_id``. Locks the rows that grant it
    until the transaction ends: the workspace's row, which a change of its
    audience updates, and the person's member row, which a removal deletes.
    A change that committed first is read here; one still to come waits."""
    listed = (
        "EXISTS (SELECT 1 FROM shared_workspace_members m"
        " WHERE m.workspace_id = s.workspace_id AND m.user_id = %(user)s"
        " FOR KEY SHARE)"
    )
    params: dict[str, Any] = {"holder": holder_id, "user": user_id, "org": org_id}
    if team_ids:
        params["teams"] = sorted(team_ids)
    reach = reach_sql("s", listed, "%(teams)s" if team_ids else None)
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT workspace_id FROM shared_workspaces "
            "WHERE holder_id = %(holder)s AND org_id = %(org)s FOR SHARE", params,
        )
        if not await cur.fetchone():
            return False
        await cur.execute(
            f"SELECT EXISTS (SELECT 1 FROM shared_workspaces s"
            f" WHERE s.holder_id = %(holder)s AND {reach})",
            params,
        )
        row = await cur.fetchone()
    return bool(row and row[0])


async def reach_held(
    conn, holder_id: str, user_id: str, org_id: str, team_ids: Collection[str]
) -> bool:
    """:func:`lock_reach` for a turn's START, on its connection: a removal
    or audience change still to come waits and then finds the run to stop
    (``turns.end_access``). Records the sender in START's transaction, so a
    refused or rolled-back turn leaves no trace, and deleting the thread
    cannot erase the association needed to revoke a copied shared-computer
    credential."""
    async with get_db_connection(conn) as conn:
        if not await lock_reach(conn, holder_id, user_id, org_id, team_ids):
            return False
        await conn.execute(
            "INSERT INTO shared_workspace_senders (workspace_id, user_id)"
            " SELECT workspace_id, %(user)s FROM shared_workspaces WHERE holder_id = %(holder)s"
            " ON CONFLICT DO NOTHING",
            {"holder": holder_id, "user": user_id},
        )
    return True


async def _one(where: str, *params: Any) -> Optional[SharedRow]:
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(f"SELECT {SHARED_COLS} FROM shared_workspaces s {where}", params)
        row = await cur.fetchone()
    return SharedRow(*row) if row else None


async def get_shared_workspace(workspace_id: str) -> Optional[SharedRow]:
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None
    return await _one("WHERE s.workspace_id = %s", workspace_id)


async def shared_of_holder(holder_id: str) -> Optional[SharedRow]:
    return await _one("WHERE s.holder_id = %s", holder_id)


async def get_member_role(workspace_id: str, user_id: str) -> Optional[Role]:
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT role FROM shared_workspace_members "
            "WHERE workspace_id = %s AND user_id = %s",
            (workspace_id, user_id),
        )
        row = await cur.fetchone()
    return row[0] if row else None


async def list_members(workspace_id: str) -> list[dict[str, Any]]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT m.user_id, m.role, m.added_by, m.added_at, u.name, u.email,
                   u.avatar_url
              FROM shared_workspace_members m
              JOIN users u ON u.user_id = m.user_id
             WHERE m.workspace_id = %s
             ORDER BY m.role, m.added_at, m.user_id
            """,
            (workspace_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def card_people(workspace_ids: list[str]) -> dict[str, dict[str, Any]]:
    """One bounded avatar sample per card, plus manager ids for fallback management."""
    if not workspace_ids:
        return {}
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            WITH ranked AS (
                SELECT m.workspace_id, m.user_id, m.role,
                       row_number() OVER (PARTITION BY m.workspace_id
                                          ORDER BY m.role, m.added_at, m.user_id) AS pos
                  FROM shared_workspace_members m
                 WHERE m.workspace_id = ANY(%s::uuid[])
            )
            SELECT r.workspace_id::text AS workspace_id, count(*) AS total,
                   array_agg(r.user_id) FILTER (WHERE r.role = 'manager') AS managers,
                   jsonb_agg(jsonb_build_object('user_id', r.user_id, 'name', u.name,
                             'email', u.email, 'avatar_url', u.avatar_url)
                             ORDER BY r.pos) FILTER (WHERE r.pos <= 4) AS avatars
              FROM ranked r LEFT JOIN users u ON r.pos <= 4 AND u.user_id = r.user_id
             GROUP BY r.workspace_id
            """,
            (workspace_ids,),
        )
        return {r["workspace_id"]: r for r in await cur.fetchall()}


async def thread_starters(workspace_id: str, limit: int) -> list[str]:
    """Who started the workspace's threads, the latest first, at most
    ``limit``: people its rows may not list, since one open to everyone in
    its organization, or naming a team, reaches people no row lists."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            SELECT created_by FROM conversation_threads
             WHERE workspace_id = %s AND created_by IS NOT NULL
             GROUP BY created_by
             ORDER BY max(created_at) DESC
             LIMIT %s
            """,
            (workspace_id, limit),
        )
        return [r[0] for r in await cur.fetchall()]


async def manager_ids(workspace_id: str) -> list[str]:
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT user_id FROM shared_workspace_members "
            "WHERE workspace_id = %s AND role = 'manager' ORDER BY added_at",
            (workspace_id,),
        )
        return [r[0] for r in await cur.fetchall()]


async def lock_org(cur, org_id: str) -> None:
    """Serialize creations in one organization, so its cap holds across
    workers: the count and the insert run under this transaction lock."""
    await cur.execute(
        "SELECT pg_advisory_xact_lock(hashtext('shared_workspaces:' || %s))",
        (org_id,),
    )


async def count_live_for_org(cur, org_id: str) -> int:
    await cur.execute(
        """
        SELECT count(*) FROM shared_workspaces s
          JOIN workspaces w ON w.workspace_id = s.workspace_id
         WHERE s.org_id = %s AND w.status <> 'deleted'
        """,
        (org_id,),
    )
    return int((await cur.fetchone())[0])


async def insert_holder(cur, holder_id: str, name: str) -> None:
    await cur.execute(
        """
        INSERT INTO users (user_id, email, name, auth_provider,
                           onboarding_completed, created_at, updated_at)
        VALUES (%s, NULL, %s, %s, FALSE, NOW(), NOW())
        """,
        (holder_id, name, HOLDER_AUTH_PROVIDER),
    )


async def insert_shared(
    cur,
    *,
    workspace_id: str,
    holder_id: str,
    org_id: str,
    everyone: bool,
    created_by: str,
    members: list[tuple[str, Role]],
    team_ids: tuple[str, ...] = (),
) -> SharedRow:
    await cur.execute(
        f"""
        INSERT INTO shared_workspaces AS s
            (workspace_id, holder_id, org_id, everyone, created_by, everyone_since)
        VALUES (%s, %s, %s, %s, %s, CASE WHEN %s THEN now() END)
        RETURNING {SHARED_COLS}
        """,
        (workspace_id, holder_id, org_id, everyone, created_by, everyone),
    )
    row = SharedRow(*await cur.fetchone())
    if team_ids:
        await _name_teams(cur, workspace_id, team_ids)
        row = replace(row, team_ids=team_ids)
    for user_id, role in members:
        await cur.execute(
            """
            INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (workspace_id, user_id) DO NOTHING
            """,
            (workspace_id, user_id, role, created_by),
        )
    return row


class AccessChanged(Exception):
    """Another manager changed the audience or Drive since we checked it."""


async def advance_access(cur, workspace_id: str, expected: int) -> None:
    # Roster checks may need the account service. Do them outside the
    # transaction, then commit only if the two sides still match.
    await cur.execute(
        "UPDATE shared_workspaces SET access_revision = access_revision + 1 "
        "WHERE workspace_id = %s AND access_revision = %s",
        (workspace_id, expected),
    )
    if not cur.rowcount:
        raise AccessChanged()


async def owe_cleanup(cur, workspace_id: str) -> bool:
    """Give the request a head start. Never postpone a previous failed cleanup."""
    await cur.execute(
        """
        UPDATE shared_workspaces SET cleanup_due_at = clock_timestamp() + interval '30 seconds'
         WHERE workspace_id = %s AND cleanup_due_at IS NULL
        """,
        (workspace_id,),
    )
    return bool(cur.rowcount)


async def claim_cleanup() -> list[tuple[str, int]]:
    # The new deadline doubles as a lease. A worker dying after this
    # transaction leaves the work available for another pass.
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            UPDATE shared_workspaces SET cleanup_due_at = now() + interval '1 minute'
             WHERE workspace_id IN (
                 SELECT workspace_id FROM shared_workspaces
                  WHERE cleanup_due_at <= now() ORDER BY cleanup_due_at
                  LIMIT 8 FOR UPDATE SKIP LOCKED
             )
            RETURNING workspace_id::text, access_revision
            """
        )
        return await cur.fetchall()


async def clear_cleanup(workspace_id: str, revision: int) -> None:
    # A later removal may have reused this marker while we were stopping work.
    async with get_db_connection() as conn:
        await conn.execute(
            "UPDATE shared_workspaces SET cleanup_due_at = NULL "
            "WHERE workspace_id = %s AND access_revision = %s AND cleanup_due_at IS NOT NULL",
            (workspace_id, revision),
        )


async def _name_teams(cur, workspace_id: str, team_ids: tuple[str, ...]) -> None:
    # Reordering an existing team must never reset its unread baseline.
    await cur.execute(
        """
        INSERT INTO shared_workspace_teams (workspace_id, team_id, position)
        SELECT %s, id, pos FROM unnest(%s::text[]) WITH ORDINALITY AS t(id, pos)
        ON CONFLICT (workspace_id, team_id) DO UPDATE SET position = EXCLUDED.position
        WHERE shared_workspace_teams.position <> EXCLUDED.position
        """,
        (workspace_id, list(team_ids)),
    )


async def set_audience(
    workspace_id: str, *, everyone: bool, team_ids: tuple[str, ...] = (),
    by: str, expected: int, sharing: ShareOut | None = None, member_context: bool | None = None,
    member_bots: bool | None = None, bot_makers: BotMakers | None = None,
    bot_outside_calls: bool | None = None, conn=None,
) -> None:
    """Commit the final audience and settings together. Only that state can owe a takedown."""
    from src.server.database.drive import publications

    async with get_db_connection(conn) as conn, conn.transaction():
        anchor = await publications.lock_takedown_anchor(conn, workspace_id)
        async with conn.cursor(row_factory=tuple_row) as cur:
            # Publication holds KEY SHARE while deciding whether a thread
            # may leave. Drain those publishers before scanning for takedowns.
            await cur.execute(
                "SELECT 1 FROM shared_workspaces WHERE workspace_id = %s FOR UPDATE", (workspace_id,)
            )
            await advance_access(cur, workspace_id, expected)
            await cur.execute(
                "DELETE FROM shared_workspace_teams WHERE workspace_id = %s AND team_id <> ALL(%s::text[])",
                (workspace_id, list(team_ids)),
            )
            await cur.execute(
                """
                UPDATE shared_workspaces SET
                    everyone_since = CASE WHEN %s THEN COALESCE(everyone_since, now()) END,
                    everyone = %s, share_out = COALESCE(%s, share_out),
                    member_context = COALESCE(%s, member_context),
                    member_bots = COALESCE(%s, member_bots),
                    bot_makers = COALESCE(%s, bot_makers),
                    bot_outside_calls = COALESCE(%s, bot_outside_calls)
                WHERE workspace_id = %s
                """,
                (
                    everyone, everyone, sharing, member_context, member_bots, bot_makers,
                    bot_outside_calls, workspace_id,
                ),
            )
            if team_ids:
                await _name_teams(cur, workspace_id, team_ids)
        await publications.owe_takedown_of_workspace(
            conn, workspace_id, by=by, reason="kept_in", anchor=anchor
        )


async def set_bot_settings(
    workspace_id: str, *, bot_makers: BotMakers | None = None, bot_outside_calls: bool | None = None
) -> bool:
    """Set who may make the workspace's bots and whether they answer calls
    from other workspaces' group chats (None keeps either), advancing its
    access revision, so a bot's create or a post that checked the old rule
    before this commits is refused at its own (:func:`hold_access`). False
    for a workspace that is no live shared workspace."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            UPDATE shared_workspaces s
               SET bot_makers = COALESCE(%s, s.bot_makers),
                   bot_outside_calls = COALESCE(%s, s.bot_outside_calls),
                   access_revision = s.access_revision + 1
              FROM workspaces w
             WHERE s.workspace_id = %s AND w.workspace_id = s.workspace_id
               AND w.status <> 'deleted'
            """,
            (bot_makers, bot_outside_calls, workspace_id),
        )
        return cur.rowcount == 1


async def hold_access(conn, workspace_id: str, revision: int) -> None:
    """In the caller's transaction, hold the workspace's access as it stood
    at ``revision``, the one the caller's rights were read at, until the
    caller commits: a change of who reaches it, who manages it, who makes
    its bots or whether they answer other workspaces' calls waits, and one that committed since raises
    :class:`AccessChanged`. Take it after the workspace's own row, the order
    a delete locks them in."""
    cur = await conn.execute(
        "SELECT 1 FROM shared_workspaces WHERE workspace_id = %s AND access_revision = %s"
        " FOR SHARE",
        (workspace_id, revision),
    )
    if await cur.fetchone() is None:
        raise AccessChanged()


async def edit_members(
    cur, workspace_id: str, caller: str, added: dict[str, Role], roles: dict[str, Role | None],
) -> None:
    """Apply the validated delta under the same revision lock as the audience."""
    if added:
        await cur.executemany(
            "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by) "
            "VALUES (%s, %s, %s, %s)",
            [(workspace_id, uid, role, caller) for uid, role in added.items()],
        )
    # Knowledge publication locks the same manager rows in user ID order.
    for uid, role in sorted(roles.items()):
        if role is None:
            await cur.execute(
                "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s",
                (workspace_id, uid),
            )
        else:
            await cur.execute(
                "UPDATE shared_workspace_members SET role = %s WHERE workspace_id = %s AND user_id = %s",
                (role, workspace_id, uid),
            )
        if cur.rowcount != 1:
            raise AccessChanged()


async def count_naming_team(org_id: str, team_id: str) -> int:
    """How many of ``org_id``'s live shared workspaces name ``team_id``."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            SELECT count(*) FROM shared_workspaces s
              JOIN workspaces w ON w.workspace_id = s.workspace_id
             WHERE s.org_id = %s AND w.status <> 'deleted' AND (
                 EXISTS (SELECT 1 FROM shared_workspace_teams t
                         WHERE t.workspace_id = s.workspace_id AND t.team_id = %s) OR EXISTS (
                     SELECT 1 FROM shared_workspace_drive g JOIN drive_spaces d USING (space_id)
                     WHERE g.workspace_id = s.workspace_id AND d.team_id = %s
                 )
             )
            """,
            (org_id, team_id, team_id),
        )
        return int((await cur.fetchone())[0])


async def transcript_folders(
    user_id: str, org_id: str, team_ids: Collection[str]
) -> list[tuple[str, str]]:
    """The names Finder needs, under the same audience as list_for_member."""
    reach = reach_sql("s", "m.user_id IS NOT NULL", "%s")
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT s.workspace_id::text, w.name
              FROM shared_workspaces s
              JOIN workspaces w ON w.workspace_id = s.workspace_id AND w.user_id = s.holder_id
              LEFT JOIN shared_workspace_members m
                ON m.workspace_id = s.workspace_id AND m.user_id = %s
             WHERE s.org_id = %s AND w.status <> 'deleted' AND {reach}
             ORDER BY s.workspace_id
            """,
            (user_id, org_id, sorted(team_ids)),
        )
        return list(await cur.fetchall())


async def list_for_member(
    user_id: str, org_id: str, team_ids: Collection[str] = ()
) -> list[tuple[SharedRow, Optional[Role]]]:
    """The live shared workspaces of ``org_id`` that ``user_id``, in the
    teams ``team_ids``, reaches (:func:`reach_sql`), with their listed role."""
    rows = await _list_for_member(user_id, org_id, team_ids, with_unread=False)
    return [(row, role) for row, role, _ in rows]


async def list_with_unread(
    user_id: str, org_id: str, team_ids: Collection[str] = ()
) -> list[tuple[SharedRow, Optional[Role], bool]]:
    """``list_for_member``, each with whether ``user_id`` has a thread there
    they have not read."""
    return await _list_for_member(user_id, org_id, team_ids, with_unread=True)


async def _list_for_member(
    user_id: str, org_id: str, team_ids: Collection[str], *, with_unread: bool
) -> list[tuple[SharedRow, Optional[Role], bool]]:
    # Imported here: the conversation readers import this module.
    from src.server.database.conversation.viewer_threads import has_unread_sql

    unread = has_unread_sql("s.workspace_id", "%(user)s") if with_unread else "FALSE"
    params: dict[str, Any] = {"user": user_id, "org": org_id, "teams": sorted(team_ids)}
    reach = reach_sql("s", "m.user_id IS NOT NULL", "%(teams)s" if team_ids else None)
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT {SHARED_COLS}, m.role AS role, {unread} AS has_unread
              FROM shared_workspaces s
              JOIN workspaces w ON w.workspace_id = s.workspace_id
              LEFT JOIN shared_workspace_members m
                ON m.workspace_id = s.workspace_id AND m.user_id = %(user)s
             WHERE s.org_id = %(org)s AND w.status <> 'deleted'
               AND {reach}
             ORDER BY w.updated_at DESC, s.workspace_id
            """,
            params,
        )
        return [(SharedRow(*r[:-2]), r[-2], bool(r[-1])) for r in await cur.fetchall()]


async def unlisted_actors(workspace_id: str, holder_id: str) -> list[str]:
    """The people not listed on the workspace who have anything of theirs
    there that losing it would end: a turn, queued message, subagent run,
    command or the computer's market-data token. Read when the workspace
    stops being open to everyone or changes its team, to ask of each whether
    they still reach it; a superset, since asking costs only a read."""
    from src.server.database.runs._outbox_sql import _LIVE_STEER_SQL, _steer_sql

    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT DISTINCT a.user_id FROM (
                SELECT r.user_id FROM conversation_responses r
                  JOIN conversation_threads t
                    ON t.conversation_thread_id = r.conversation_thread_id
                 WHERE t.workspace_id = %(ws)s AND r.status = 'in_progress'
                UNION
                SELECT o.payload->>'member' FROM hook_outbox o
                  JOIN conversation_threads t USING (conversation_thread_id)
                 WHERE t.workspace_id = %(ws)s AND {_steer_sql(_LIVE_STEER_SQL)}
                UNION
                SELECT x.user_id FROM subagent_runs x
                  JOIN conversation_threads t ON t.conversation_thread_id = x.thread_id
                 WHERE t.workspace_id = %(ws)s AND x.status = 'in_progress'
                UNION
                SELECT c.user_id FROM command_runs c
                 WHERE c.workspace_id = %(ws)s AND c.status = 'running' AND c.stopped_by IS NULL
                UNION
                SELECT k.user_id FROM computer_data_tokens k
                  JOIN computers m USING (computer_id)
                 WHERE m.user_id = %(holder)s
            ) a
             WHERE a.user_id IS NOT NULL AND a.user_id <> %(holder)s
               AND NOT EXISTS (SELECT 1 FROM shared_workspace_members sm
                                WHERE sm.workspace_id = %(ws)s AND sm.user_id = a.user_id)
             ORDER BY a.user_id
            """,
            {"ws": workspace_id, "holder": holder_id},
        )
        return [r[0] for r in await cur.fetchall()]


def former_member_sql(
    user_col: str, workspace: str, user: Optional[str], revision: str | None = None,
) -> str:
    """The predicate that ``user_col`` names someone who lost the workspace
    ``workspace``: the person the placeholder ``user`` binds, or with None
    anyone not listed on it now (people who reached it only through
    everyone)."""
    # Each work selection or update observes the same revision as the reach
    # check. A workspace reopened in between can already have fresh work.
    fence = (
        f"EXISTS (SELECT 1 FROM shared_workspaces rev WHERE rev.workspace_id = {workspace}"
        f" AND rev.access_revision = {revision}) AND "
    ) if revision else ""
    if user is not None:
        return f"{fence}{user_col} = {user}"
    # A bulk pass is only valid while the workspace remains invite-only.
    # It can be reopened between discovery and the command/queue updates.
    return f"""{fence}EXISTS (SELECT 1 FROM shared_workspaces scope
                   WHERE scope.workspace_id = {workspace} AND NOT scope.everyone
                     AND NOT EXISTS (SELECT 1 FROM shared_workspace_teams st
                                     WHERE st.workspace_id = scope.workspace_id))
               AND NOT EXISTS (SELECT 1 FROM shared_workspace_members m
                               WHERE m.workspace_id = {workspace} AND m.user_id = {user_col})"""


async def running_work(
    workspace_id: Optional[str], user_id: Optional[str], *, revision: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Turns and subagent runs in progress in a shared workspace's threads,
    each with its workspace and holder: in ``workspace_id``, or with None in
    every shared workspace, whose sender is ``user_id`` or with None anyone
    not listed on it now (for one workspace only)."""
    where = "x.status = 'in_progress' AND " + former_member_sql(
        "x.user_id", "s.workspace_id", "%(user)s" if user_id is not None else None,
        "%(revision)s" if revision is not None else None,
    )
    if workspace_id is not None:
        where += " AND s.workspace_id = %(ws)s"
    params = {"ws": workspace_id, "user": user_id, "revision": revision}
    shared = """
        JOIN conversation_threads t ON t.conversation_thread_id = x.{thread}
        JOIN shared_workspaces s ON s.workspace_id = t.workspace_id
    """
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT x.conversation_response_id, x.conversation_thread_id,
                   s.workspace_id::text AS workspace_id, s.holder_id
              FROM conversation_responses x {shared.format(thread="conversation_thread_id")}
             WHERE {where}
            """,
            params,
        )
        turns = [dict(r) for r in await cur.fetchall()]
        await cur.execute(
            f"""
            SELECT x.thread_id, x.task_id, x.task_run_id,
                   s.workspace_id::text AS workspace_id, s.holder_id
              FROM subagent_runs x {shared.format(thread="thread_id")}
             WHERE {where}
            """,
            params,
        )
        tasks = [dict(r) for r in await cur.fetchall()]
    return turns, tasks


async def workspaces_running_commands_of(user_id: str) -> list[str]:
    """The shared workspaces where ``user_id`` has a background command
    running that nobody has asked to stop."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            SELECT DISTINCT s.workspace_id::text
              FROM command_runs c
              JOIN shared_workspaces s ON s.workspace_id = c.workspace_id
             WHERE c.user_id = %s AND c.status = 'running' AND c.stopped_by IS NULL
            """,
            (user_id,),
        )
        return [r[0] for r in await cur.fetchall()]


async def computers_minting_as_former(
    workspace_id: str, holder_id: str, user_id: Optional[str], *, revision: int | None = None,
) -> list[tuple[str, str]]:
    """The shared computer, when its market-data token was last minted as
    ``user_id``, or with ``user_id`` None, as anyone not listed on the
    workspace now. The holder's own token is no one's."""
    who = former_member_sql(
        "t.user_id", "%(ws)s", "%(user)s" if user_id is not None else None,
        "%(revision)s" if revision is not None else None,
    )
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT t.computer_id::text, t.user_id
              FROM computer_data_tokens t JOIN computers c USING (computer_id)
             WHERE c.user_id = %(holder)s AND t.user_id <> c.user_id AND {who}
            """,
            {"ws": workspace_id, "holder": holder_id, "user": user_id, "revision": revision},
        )
        return await cur.fetchall()


async def shared_computers_minting_as(user_id: str) -> list[tuple[str, str, str]]:
    """The shared workspaces (id, holder, computer) whose computer's token
    was last minted as ``user_id``."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """
            SELECT s.workspace_id::text, s.holder_id, t.computer_id::text
              FROM computer_data_tokens t
              JOIN computers c USING (computer_id)
              JOIN shared_workspaces s ON s.holder_id = c.user_id
             WHERE t.user_id = %(user)s
            """,
            {"user": user_id},
        )
        return [(r[0], r[1], r[2]) for r in await cur.fetchall()]


async def shared_cli_computers_for(
    user_id: str, org_id: str | None, team_ids: Collection[str], *, departed_only: bool = False,
) -> list[str]:
    """Shared credentials a member could have used, even while idle.

    On ordinary membership changes, exclude workspaces they still reach.

    A suspension can remove the user's teams from the account response.
    Include prior senders even if their only access was through a team.
    """
    audience = reach_sql("s", "FALSE", "%(teams)s")
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT k.computer_id::text
              FROM computer_cli_tokens k
              JOIN shared_workspaces s ON s.holder_id = k.user_id
              LEFT JOIN shared_workspace_members m
                ON m.workspace_id = s.workspace_id AND m.user_id = %(user)s
             WHERE (NOT %(departed)s OR s.org_id IS DISTINCT FROM %(org)s
                    OR (m.user_id IS NULL AND NOT {audience}))
               AND ((s.org_id = %(org)s AND {audience}) OR m.user_id IS NOT NULL
                OR EXISTS (SELECT 1 FROM computer_data_tokens d
                            WHERE d.computer_id = k.computer_id AND d.user_id = %(user)s)
                OR EXISTS (SELECT 1 FROM shared_workspace_senders r
                            WHERE r.workspace_id = s.workspace_id AND r.user_id = %(user)s))
            """,
            {"org": org_id, "teams": list(team_ids), "user": user_id, "departed": departed_only},
        )
        return [r[0] for r in await cur.fetchall()]


async def get_live_in_org(workspace_id: str, org_id: str) -> Optional[SharedRow]:
    """The shared workspace, while it is live and ``org_id``'s; None for
    one of another organization, so the console never reaches it."""
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None
    return await _one(
        "JOIN workspaces w ON w.workspace_id = s.workspace_id"
        " WHERE s.workspace_id = %s AND s.org_id = %s AND w.status <> 'deleted'",
        workspace_id, org_id,
    )


async def make_manager(
    workspace_id: str, user_id: str, added_by: str, *, expected: int, conn=None,
) -> Optional[Role]:
    """Make ``user_id`` a manager, adding them when not listed. Their role
    before (None when they were not listed)."""
    async with get_db_connection(conn) as conn, conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
        await advance_access(cur, workspace_id, expected)
        await cur.execute(
            """
            WITH old AS (
                SELECT role FROM shared_workspace_members
                 WHERE workspace_id = %(ws)s AND user_id = %(user)s
            )
            INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by)
            VALUES (%(ws)s, %(user)s, 'manager', %(by)s)
            ON CONFLICT (workspace_id, user_id) DO UPDATE SET role = 'manager'
            RETURNING (SELECT role FROM old)
            """,
            {"ws": workspace_id, "user": user_id, "by": added_by},
        )
        row = await cur.fetchone()
    return row[0] if row else None
