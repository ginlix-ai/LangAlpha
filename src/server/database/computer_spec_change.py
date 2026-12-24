"""The spec change record on a computer row: one claim, one heartbeat, one settle.

``computers.spec_change`` holds a :class:`ComputerSpecChange`. The claim, the
heartbeat and the settle are each a single conditional UPDATE, so the row
itself is the mutex between workers: a claim wins only over no change, a
finished one, or one gone stale, and a heartbeat or a settle lands only on
the claim that ran it.
"""

from typing import Any, Dict, Optional
from uuid import uuid4

from psycopg.types.json import Json

from src.server.database.computer import _computer_cursor
from src.server.database.sql_fences import (
    COMPUTER_COLS,
    shadowed_write,
    spec_change_stale,
)


# The keys the SQL below reads. The rest of the record is written from the
# dicts built here; a unit test holds both to ComputerSpecChange's fields.
_OWNED_BY_CLAIM = "spec_change->>'claim_id' = %(claim_id)s"
_IN_PROGRESS = "spec_change->>'state' = 'in_progress'"
# The config key that marks a size the owner chose: a change settling
# succeeded writes it, as does a create at a size the owner picked
# (spec_change.sized_by_owner reads it).
SIZED_BY_OWNER = "sized_by_owner"
# A size the owner reached is theirs, whatever a later change does: the
# success settle, a failed one whose rebuild was reached, and the takeover
# that is such a settle all write it.
_OWNER_SIZED = (
    "COALESCE(c.config, '{}'::jsonb)"
    f" || jsonb_build_object('{SIZED_BY_OWNER}', true)"
)


# ``from_ref`` is the sandbox the change's own tier write was fenced on
# (``set_computer_resource_tier``), and ``bound_tier`` the size the last bind
# under the change built its sandbox at (``bind_provider_ref_statement``). A
# failed change whose row names another sandbox since, built at its target,
# has a machine a cancel after the bind keeps: it counts as reached, or the
# revert would put the old tier on the row over it. A sandbox bound since at
# another size (a recovery sized before the tier write, an attach of one it
# did not build) is not the change's, and a change that failed before its
# tier write lacks ``from_ref``: both settle failed, as every failure did
# before.
# Never NULL, since the takeover negates it: a record with no bind since
# would otherwise neither revert nor keep.
_REBUILT = (
    "COALESCE(c.spec_change ? 'from_ref'"
    " AND c.provider_ref IS NOT NULL"
    " AND c.provider_ref IS DISTINCT FROM c.spec_change->>'from_ref'"
    " AND c.spec_change->>'bound_tier' = c.spec_change->>'target_tier', FALSE)"
)


# A claim that takes over a stale record is the settle its dead worker never
# ran, so it carries the same tier decision: a record whose sandbox was
# rebuilt keeps its tier, as its settle would have, and any other goes back to
# where that change started while the row still reads its target. Without the
# revert the row says target over a machine still at the old size, and a retry
# to that tier is a same-tier no-op that never rebuilds. A dead change that
# never rebuilt may still have got as far as tearing the sandbox down, which
# the row cannot tell, so that claim also records ``took_over`` and the run
# rebuilds even when the reverted tier matches the request: a retry back to
# the old tier over a machine left at the target size must not be a no-op.
_REVERT_TIER = (
    "CASE WHEN c.resource_tier = c.spec_change->>'target_tier'"
    " THEN COALESCE(c.spec_change->>'from_tier', c.resource_tier)"
    " ELSE c.resource_tier END"
)
_UNSETTLED = f"({spec_change_stale('c.')} AND NOT {_REBUILT})"
_TAKEOVER_TIER = (
    f"CASE WHEN {_UNSETTLED} THEN {_REVERT_TIER}"
    " ELSE c.resource_tier END"
)


def claim_record(target_tier: str, claim_id: str) -> Dict[str, Any]:
    """The claim's fields that Python decides; the row adds from_tier and the
    clocks, and the change's tier write adds from_ref."""
    return {
        "target_tier": target_tier,
        "state": "in_progress",
        "error": None,
        "finished_at": None,
        "claim_id": claim_id,
    }


def outcome_record(state: str, error: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """The settle's fields that Python decides; the row adds finished_at."""
    return {"state": state, "error": error}


async def claim_computer_spec_change(
    computer_id: str,
    *,
    target_tier: str,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Record a spec change as in progress unless a fresh one already is.

    ``from_tier`` is read off the row inside the UPDATE, so it is the tier the
    claim actually displaced. A stale claim (its worker died without settling)
    is taken over with the settle it never ran in the same statement,
    workspace shadows included, so ``from_tier`` names the tier that settle
    left; one that left the machine's size unknown is marked ``took_over`` so
    the run rebuilds whatever the tiers say. Returns None when a fresh change
    holds the row or the computer is gone; the claim's id is in
    ``spec_change.claim_id``.
    """
    record = claim_record(target_tier, str(uuid4()))
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            shadowed_write(
                authority="computer",
                computer_set=(
                    f"resource_tier = {_TAKEOVER_TIER},\n"
                    f"                    config = CASE WHEN {spec_change_stale('c.')}"
                    f" AND {_REBUILT} THEN {_OWNER_SIZED}"
                    " ELSE c.config END,\n"
                    "                    spec_change = %(record)s::jsonb"
                    " || jsonb_build_object("
                    f"'from_tier', COALESCE({_TAKEOVER_TIER}, 'standard'),"
                    " 'started_at', to_jsonb(NOW()),"
                    " 'heartbeat_at', to_jsonb(NOW()),"
                    f" 'took_over', to_jsonb({_UNSETTLED}))"
                ),
                workspace_set="resource_tier = comp.resource_tier",
                computer_guard=(
                    "\n                  AND (c.spec_change IS NULL"
                    "\n                       OR c.spec_change->>'state'"
                    " IS DISTINCT FROM 'in_progress'"
                    f"\n                       OR {spec_change_stale('c.')})"
                ),
                computer_returning=COMPUTER_COLS,
                workspace_returning="w.workspace_id",
                select=f"SELECT {COMPUTER_COLS} FROM comp",
            ),
            {"record": Json(record), "computer_id": computer_id},
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def heartbeat_computer_spec_change(
    computer_id: str,
    *,
    claim_id: str,
    conn=None,
) -> bool:
    """Stamp the claim's heartbeat; False once the claim no longer holds the row.

    The one fenced write a runner makes to learn it still owns the change: a
    takeover replaced the claim id and a settle ended the record, and either
    leaves nothing here to match. ``updated_at`` is left alone, as for a disk
    reading: the change observing itself is not an edit of the row.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET spec_change = spec_change
                || jsonb_build_object('heartbeat_at', to_jsonb(NOW()))
            WHERE computer_id = %(computer_id)s
              AND {_IN_PROGRESS}
              AND {_OWNED_BY_CLAIM}
            """,
            {"computer_id": computer_id, "claim_id": claim_id},
        )
        return cur.rowcount > 0


async def settle_computer_spec_change(
    computer_id: str,
    *,
    claim_id: str,
    error: Optional[Dict[str, Any]] = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Write the outcome of the claim ``claim_id``; a failure also reverts the tier.

    One statement, so no reader sees a failed outcome beside the tier the
    change never reached. The revert is safe because the claim excludes a
    concurrent change, and it only applies while the row still reads the
    target tier: a failure before the change persisted anything leaves the
    tier alone, whoever else wrote it. Workspace shadows follow the tier, as
    every tier write keeps them. A failure after the rebuild bound a new
    sandbox settles as reached instead (``_REBUILT``), decided in the same
    statement from the row itself. A settle for a claim that was taken over
    matches nothing and returns None.
    """
    params = {
        "computer_id": computer_id,
        "claim_id": claim_id,
        "outcome": Json(outcome_record("failed" if error else "succeeded", error)),
        "reached": Json(outcome_record("succeeded", None)),
    }
    new_record = (
        "spec_change = c.spec_change || %(outcome)s::jsonb"
        " || jsonb_build_object('finished_at', to_jsonb(NOW()))"
    )
    async with _computer_cursor(conn) as cur:
        if error is None:
            # A size the owner reached is theirs, whatever a later change does
            # (spec_change.sized_by_owner reads this mark).
            await cur.execute(
                f"""
                UPDATE computers c
                SET {new_record},
                    config = {_OWNER_SIZED}
                WHERE c.computer_id = %(computer_id)s
                  AND c.{_IN_PROGRESS}
                  AND c.{_OWNED_BY_CLAIM}
                RETURNING {COMPUTER_COLS}
                """,
                params,
            )
        else:
            await cur.execute(
                shadowed_write(
                    authority="computer",
                    computer_set=(
                        "spec_change = c.spec_change"
                        f" || CASE WHEN {_REBUILT} THEN %(reached)s::jsonb"
                        " ELSE %(outcome)s::jsonb END"
                        " || jsonb_build_object('finished_at', to_jsonb(NOW())),\n"
                        f"                    resource_tier = CASE WHEN {_REBUILT}"
                        f" THEN c.resource_tier ELSE {_REVERT_TIER} END,\n"
                        f"                    config = CASE WHEN {_REBUILT}"
                        f" THEN {_OWNER_SIZED} ELSE c.config END"
                    ),
                    workspace_set="resource_tier = comp.resource_tier",
                    computer_fence="",
                    computer_guard=(
                        f"\n                  AND c.{_IN_PROGRESS}"
                        f"\n                  AND c.{_OWNED_BY_CLAIM}"
                    ),
                    computer_returning=COMPUTER_COLS,
                    workspace_returning="w.workspace_id",
                    select=(
                        f"SELECT {COMPUTER_COLS},"
                        " (SELECT count(*) FROM shadow) AS shadowed_workspaces"
                        " FROM comp"
                    ),
                ),
                params,
            )
        row = await cur.fetchone()
    return dict(row) if row else None
