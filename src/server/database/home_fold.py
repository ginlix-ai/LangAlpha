"""Folding an account's former Home rows into the Home its id derives.

A Home's id derives from the user id it was made for, so a row only stops
matching its owner when it changes accounts: an account merge moves an
account's rows onto the account it joins, its Home included, under an id
derived from the merged account. The account would then list two "All
workspaces" entries, one holding the merged account's conversations. The fold
moves what that row holds into Home and retires it, so the history reads as
one.

Only a never-bound row folds: a bound one owns a folder on its computer, which
moving rows cannot carry. A row with a run in progress waits for a later
resolve, by the busy rule a delete uses. Nothing in the workspace memory tier
moves, because an unbound row's agent never had one.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from psycopg.rows import dict_row

import src.packs as packs
from src.server.database.conversation.threads_write import (
    lock_thread_index,
    next_thread_index_sql,
)
from src.server.database.pool import get_db_connection
from src.server.database.runs.lifecycle import workspace_has_live_runs
from src.server.database.user_lock import lock_user_writes

logger = logging.getLogger(__name__)

# Every table keyed by a workspace either moves or stays, here or in the
# ``PackFold`` of the pack that owns it, and a test reads the schema for any it
# finds in none of them, so a new one gets a decision.
MOVES: dict[str, str] = {
    # Before the threads, in this order: a row continues its pinned thread
    # only where both live, so it moves with the thread wherever it was stored.
    "automations": """
        UPDATE automations SET workspace_id = %(home)s
        WHERE workspace_id = %(former)s OR conversation_thread_id IN (
            SELECT conversation_thread_id FROM conversation_threads
            WHERE workspace_id = %(former)s
        )
    """,
    # thread_index is unique per workspace, so a row's threads append after
    # Home's in the order they were started. updated_at stays, so the thread
    # list keeps its order.
    "conversation_threads": f"""
        WITH moved AS (
            SELECT conversation_thread_id,
                   {next_thread_index_sql("%(home)s")}
                     + ROW_NUMBER() OVER (ORDER BY created_at, thread_index) - 1
                     AS thread_index
            FROM conversation_threads WHERE workspace_id = %(former)s
        )
        UPDATE conversation_threads t
        SET workspace_id = %(home)s, thread_index = moved.thread_index
        FROM moved WHERE t.conversation_thread_id = moved.conversation_thread_id
    """,
    # A run's place is its thread's workspace, and a usage row outlives its
    # thread: left on the retired row, a run whose thread is later deleted
    # would read as some other workspace's.
    "conversation_usages": """
        UPDATE conversation_usages SET workspace_id = %(home)s
        WHERE workspace_id = %(former)s
    """,
    # A paid call with no known thread is charged to the latest thread of the
    # workspace it ran in, and those threads are now Home's.
    "metered_vendor_calls": """
        UPDATE metered_vendor_calls SET workspace_id = %(home)s
        WHERE workspace_id = %(former)s
    """,
    # A chart's record holds comments on Home's own chart, answered by Home's
    # threads, which move above; a Drive file's record is kept in its owner's
    # Home. One Home already has a record of was merged into it first
    # (``_merge_colliding_records``). A file's record stays with the sandbox
    # state below: its path names a file on a computer.
    "share_links": """
        UPDATE share_links SET workspace_id = %(home)s
        WHERE workspace_id = %(former)s AND kind IN ('chart', 'drive')
    """,
}

_SANDBOX = "sandbox state, and a never-bound row has no sandbox"

STAYS: dict[str, str] = {
    "workspace_files": _SANDBOX,
    "workspace_file_uploads": _SANDBOX,
    "livefs_links": _SANDBOX,
    "sandbox_egress_grants": _SANDBOX,
    "sandbox_egress_grant_claims": _SANDBOX,
    "computers": "origin_workspace_id names the workspace a sandbox was adopted "
    "from, and a never-bound row has no sandbox",
    "workspace_mcp_servers": "Home's own MCP selection wins",
    "workspace_mcp_tool_schemas": "cached for the MCP selection, where Home's wins",
    "workspace_vault_secrets": "Home's own secret selection wins",
    "command_runs": "a command runs on the row's computer, and a never-bound row has none",
    "workspace_moves": "a record of the row's own moves, and a never-bound row has none",
    "user_skills": "nothing offers Home as a skill's workspace, so a former Home holds none",
    "workspace_skill_disables": "Home's own skill selection wins",
    "user_subagents": "its workspace_id is reserved and always NULL, so a former Home holds none",
    "bots": "nothing offers Home as a bot's workspace, so a former Home holds none; "
    "a bot's conversation in it moves with its threads",
    "bot_seats": "a bot is seated only on a shared workspace, so a former Home holds none",
    "bot_file_copies": "a record of a copy on the row's computer: one against a former "
    "Home reads as not there, and the next call copies the file again",
    "shared_workspaces": "a Home is never shared, so a former Home holds none",
    "shared_workspace_members": "a Home is never shared, so a former Home holds none",
    "shared_workspace_teams": "a Home is never shared, so a former Home holds none",
    "shared_workspace_senders": "a Home is never shared, so a former Home holds none",
    "shared_workspace_drive": "a Home is never shared, so a former Home holds none",
    "activity_events": "a record of where it happened",
    "drive_versions": "a record of where the save was made; its thread is found by thread_id",
    "drive_memo_events": "a record of where the mark was changed; its thread is found by thread_id",
    "org_catalog_versions": "source_workspace_id records where a version was published from",
}


@dataclass(frozen=True)
class PackFold:
    """What one pack's tables do in the fold (``ServerPart.home_fold``).

    ``prepare`` runs first for each former row, on the fold's cursor and with
    its ``params`` (``home`` and ``former``), before the server merges the
    records the two Homes share. ``moves`` are statements run with the same
    params after the server's own moves, one per table, and ``stays`` names
    each of the pack's tables left on the retired row with why.
    """

    moves: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    stays: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    prepare: Callable[[Any, Mapping[str, str]], Awaitable[None]] | None = None


def running_folds() -> tuple[PackFold, ...]:
    """The running packs' folds, in pack order: a pack that does not run
    moves nothing, since its tables may not exist."""
    return tuple(make() for _, make in packs.declared("home_fold").running)


def pack_folds() -> tuple[tuple[str, PackFold], ...]:
    """Every pack's fold on disk, running or not, by pack name: the tables
    the packs account for, which are in the schema either way."""
    return tuple((name, make()) for name, make in packs.declared("home_fold").all)


_HAS_FORMER = """
    SELECT EXISTS (
        SELECT 1 FROM workspaces
        WHERE user_id = %s AND status = 'unbound' AND workspace_id <> %s
    ) AS found
"""

# The delete convention: a tombstone, which no longer reads as a Home.
_RETIRE = """
    UPDATE workspaces SET status = 'deleted', is_pinned = FALSE
    WHERE workspace_id = %(former)s
"""


async def fold_former_homes(user_id: str, home_id: str, conn=None) -> list[str]:
    """Move the user's former Home rows into ``home_id`` and retire them.

    Returns the ids retired. Every Home resolve lands here, so a user with no
    former row costs one unlocked read and no transaction.
    """
    async with get_db_connection(conn) as owned:
        async with owned.cursor(row_factory=dict_row) as cur:
            await cur.execute(_HAS_FORMER, (user_id, home_id))
            if not (await cur.fetchone())["found"]:
                return []

        folded: list[str] = []
        folds = running_folds()
        moves = {**MOVES, **{t: sql for fold in folds for t, sql in fold.moves.items()}}
        moved = dict.fromkeys(moves, 0)
        async with owned.transaction(), owned.cursor(row_factory=dict_row) as cur:
            await lock_user_writes(cur, user_id)
            # Home's numbering, before any row lock: a thread started in Home
            # meanwhile would read the same next index as the threads moved in.
            await lock_thread_index(cur, home_id)
            # Locked before the busy check, so the check sees a turn admitted
            # meanwhile: admission holds the row FOR SHARE until its run is
            # recorded.
            await cur.execute(
                """
                SELECT workspace_id FROM workspaces
                WHERE user_id = %s AND status = 'unbound' AND workspace_id <> %s
                ORDER BY created_at
                FOR UPDATE
                """,
                (user_id, home_id),
            )
            # One row at a time, so each sees what the last moved into Home.
            for row in await cur.fetchall():
                former = str(row["workspace_id"])
                if await workspace_has_live_runs(cur, former):
                    continue
                params = {"home": home_id, "former": former}
                for fold in folds:
                    if fold.prepare is not None:
                        await fold.prepare(cur, params)
                await _merge_colliding_records(cur, params)
                for table, statement in moves.items():
                    await cur.execute(statement, params)
                    moved[table] += cur.rowcount
                await cur.execute(_RETIRE, params)
                folded.append(former)

    if folded:
        logger.info(
            f"[home_fold] user={user_id} folded {folded} into {home_id} (moved {moved})"
        )
    return folded


async def _merge_colliding_records(cur, params: dict[str, str]) -> None:
    """Move the comments on each of the former row's chart or Drive records
    whose chart or file Home already has a record of onto Home's, numbered
    after its last, and drop the emptied record: one chart or file has one
    record per workspace, and a comment's number is unique on its record. Home's record is locked first,
    so a comment made there meanwhile cannot take a number moved in. The
    former record's binding goes along when Home's has none: its thread moves
    into Home with the rest, so it is still where those comments went."""
    await cur.execute(
        """
        SELECT o.artifact_id::text AS old, h.artifact_id::text AS new,
               h.last_comment_number, o.bound_thread_id AS old_bound
        FROM share_links o
        JOIN share_links h
          ON h.workspace_id = %(home)s AND h.kind = o.kind AND h.path = o.path
        WHERE o.workspace_id = %(former)s AND o.kind IN ('chart', 'drive')
        ORDER BY h.artifact_id
        FOR UPDATE OF o, h
        """,
        params,
    )
    for pair in await cur.fetchall():
        await cur.execute(
            """
            UPDATE artifact_comments c
            SET artifact_id = %(new)s, number = %(last)s + m.rank
            FROM (
                SELECT comment_id, ROW_NUMBER() OVER (ORDER BY number) AS rank
                FROM artifact_comments WHERE artifact_id = %(old)s
            ) m
            WHERE c.comment_id = m.comment_id
            """,
            {"new": pair["new"], "old": pair["old"], "last": pair["last_comment_number"]},
        )
        await cur.execute(
            """
            UPDATE share_links
            SET last_comment_number = last_comment_number + %s,
                bound_thread_id = COALESCE(bound_thread_id, %s)
            WHERE artifact_id = %s
            """,
            (cur.rowcount, pair["old_bound"], pair["new"]),
        )
        await cur.execute("DELETE FROM share_links WHERE artifact_id = %s", (pair["old"],))
