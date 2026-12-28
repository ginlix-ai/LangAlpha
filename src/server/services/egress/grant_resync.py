"""Whole-set grant sync that survives being superseded mid-flight."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from src.server.database.egress_grants import GrantRef, sync_egress_grants
from src.server.services.mcp_config import resolve_mcp_config

logger = logging.getLogger(__name__)

_MAX_ATTEMPTS = 3
#: Workspaces one save syncs at a time; each sync holds a database connection.
_LANES = 4


async def sync_grants_until_current(
    base_config: Any,
    *,
    user_id: str,
    workspace_id: str,
    refs: Callable[[Any], Awaitable[Sequence[GrantRef]]],
) -> bool:
    """Retire this project's out-of-scope grants, re-resolving if superseded.

    Out of scope means no live project on the machine resolves it any more:
    the grant set belongs to the computer, and the DB layer spares what a
    sibling still holds.

    ``sync_egress_grants`` touches no row and returns None when the config
    version moved under it, on the reading that a newer sync owns the set. That
    holds only for a bumper that then syncs the whole set itself, and not every
    bumper does: a binding PATCH bumps every workspace of the user and rewrites
    policy on the grants that exist, without ever resolving scope or revoking
    one. A revocation losing that race would be dropped, and both requests would
    answer 200 while the grant stayed active for an in-flight turn.

    Re-resolving is what makes the retry correct rather than hopeful: the winner
    has committed by the time this loses, so the next resolve carries both the
    winner's version and the change this call is here to apply. The resolve
    reads the database and dials nobody, and the bumpers competing for one
    workspace are finite, so a small attempt cap is enough.

    Returns whether the grants were actually written.
    """
    for attempt in range(_MAX_ATTEMPTS):
        resolved = await resolve_mcp_config(base_config, user_id, workspace_id)
        synced = await sync_egress_grants(
            user_id=user_id,
            workspace_id=workspace_id,
            refs=await refs(resolved),
            config_version=resolved.version,
        )
        if synced is not None:
            return True
        logger.info(
            "[EGRESS] grant sync superseded, re-resolving workspace=%s attempt=%d",
            workspace_id,
            attempt + 1,
        )
    logger.warning(
        "[EGRESS] grant sync still superseded after %d attempts workspace=%s; "
        "an out-of-scope grant may stay active until the next acquire",
        _MAX_ATTEMPTS,
        workspace_id,
    )
    return False


async def sync_workspace_grants_now(workspace_id: str, user_id: str) -> bool:
    """Retire a workspace's out-of-scope relay grants before replying.

    False when newer changes kept superseding it and nothing was retired.

    ``schedule_proactive_apply`` converges these too, but it sleeps first and
    swallows its own failures, so between the 200 and that task a turn already
    in flight still holds an active grant for a server the workspace no longer
    resolves. The relay authorizes against the grant row on every request, so
    retiring the row here is what actually stops the next call; the scheduled
    apply still runs, because it is what pushes the new credential file into
    the sandbox.

    The kept set is the one ``sync_egress_relay`` keeps, which is why it is
    read from the same ``grant_scope``: narrowing it to the directly bound
    servers would retire the grants the sandbox wrappers dial through.
    """
    from src.server import runtime
    from src.server.services.egress.grant_scope import grant_refs, user_snapshots

    base_config = runtime.agent_config
    if base_config is None:
        return True
    snapshots = await user_snapshots(user_id)
    # Not raised when the retries are exhausted: ``schedule_proactive_apply``
    # runs behind it and re-resolves, so the retirement has somewhere else to
    # land, and failing the toggle would be the harsher answer to a race that
    # fixes itself. A row on no computer has no apply behind it, but no turn
    # holds its grants either: the turn that binds it syncs the whole set.
    return await sync_grants_until_current(
        base_config,
        user_id=user_id,
        workspace_id=workspace_id,
        refs=lambda resolved: grant_refs(
            resolved, user_id=user_id, snapshots=snapshots
        ),
    )


async def _stand_in_of(user_id: str, workspace_ids: Sequence[str]) -> list[str]:
    """Home's stand-in when Home is among the workspaces: it runs Home's turns
    with Home's selection, on a computer and grants of its own."""
    from src.server.database.home_stand_in import read_stand_in
    from src.server.database.home_workspace import (
        get_home_stand_in_id,
        get_home_workspace_id,
    )

    if get_home_workspace_id(user_id) not in workspace_ids:
        return []
    try:
        placed = await read_stand_in(user_id) is not None
    except Exception:
        logger.exception("[EGRESS] could not read Home's stand-in; syncing it anyway")
        placed = True
    return [get_home_stand_in_id(user_id)] if placed else []


async def retire_switched_off(user_id: str, workspace_ids: Sequence[str]) -> None:
    """Make a saved switch-off in several workspaces bite now.

    Never raises: the save is committed. A workspace whose grants could not be
    retired gets the apply its own switch schedules, because a turn already
    running there would otherwise keep the connector until it ends.
    """
    if not workspace_ids:
        return
    from src.server.services.mcp_apply import schedule_proactive_apply

    ids = [*workspace_ids, *await _stand_in_of(user_id, workspace_ids)]
    lanes = asyncio.Semaphore(_LANES)

    async def sync(workspace_id: str) -> None:
        async with lanes:
            try:
                retired = await sync_workspace_grants_now(workspace_id, user_id)
            except Exception:
                logger.exception(
                    "[EGRESS] switched off in workspace %s; its grants were not "
                    "retired, applying in the background", workspace_id,
                )
                retired = False
        if not retired:
            schedule_proactive_apply(workspace_id, user_id)

    await asyncio.gather(*(sync(ws) for ws in ids))
