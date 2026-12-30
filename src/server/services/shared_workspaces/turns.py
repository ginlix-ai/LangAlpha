"""Turns in a shared workspace: stopping a former member's, and which of a
thread's earlier turns a member may replace or answer. A send into a thread
while another member's turn runs is refused at admission
(``admission_gate.wait_or_steer``)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime
from typing import Any, Optional

from fastapi import HTTPException

from src.utils.cache.redis_cache import get_cache_client
from src.server.contracts.status import Stopper
from src.server.database.conversation import senders
from src.server.database.runs import lifecycle as tl_db
from src.server.database.runs import restart_resume as rr_db
from src.server.database.runs import subagent_runs as sr_db
from src.server.database.runs.command_runs import request_former_member_stops
from src.server.database.runs.steers import drop_former_member_steers
from src.server.database import shared_workspaces as db
from src.server.database import workspace as workspace_db
from src.server.database.shared_workspaces import (
    SharedRow,
    computers_minting_as_former,
    running_work,
    shared_computers_minting_as,
)
from src.server.services import account, cancel_dispatch, cli_tokens, data_tokens, preview_capabilities
from src.server.services.membership import membership_epoch
from src.server.services.sweep_loop import JitteredSweeper
from src.server.services.shared_workspaces.access import shared_access, verdict
from src.server.database.shared_workspaces import is_holder

logger = logging.getLogger(__name__)


async def stop_turns_of_former_members(
    workspace_id: str, user_id: Optional[str], *, revision: int | None = None,
) -> None:
    """Stop the turns, subagent tasks and background commands that someone
    who lost access to the workspace has running there, as a suspension
    stops an account's. The messages they had queued are dropped: only a
    turn of theirs could take one, and they send no more here."""
    turns, tasks = await running_work(workspace_id, user_id, revision=revision)
    for run in turns:
        # Recorded as an agent's stop: no person asked for it.
        await cancel_dispatch.cancel_workflow(
            str(run["conversation_thread_id"]),
            str(run["conversation_response_id"]),
            by="agent",
        )
    for run in tasks:
        await cancel_dispatch.cancel_subagent_task(
            str(run["thread_id"]), str(run["task_id"]), task_run_id=str(run["task_run_id"])
        )
    # The watcher's next pass ends each one, with no report.
    commands = await request_former_member_stops(workspace_id, user_id, revision=revision)
    queued = await drop_former_member_steers(workspace_id, user_id, revision=revision)
    if turns or tasks or commands or queued:
        logger.info(
            "[shared] stopped %d turns, %d tasks and %d commands of a former member "
            "in %s, and dropped %d queued messages",
            len(turns), len(tasks), len(commands), workspace_id, queued,
        )


async def revoke_former_members_tokens(
    workspace_id: str, holder_id: str, user_id: Optional[str], *, revision: int | None = None,
) -> None:
    """End the shared computer's market-data token when it was minted on the
    seat of someone who lost access (``user_id``, or with None anyone no
    longer listed), and forget them as whom the sweep refreshes it, so the
    next token is minted by a member's turn."""
    tokens = await computers_minting_as_former(workspace_id, holder_id, user_id, revision=revision)
    fence = (workspace_id, revision) if revision is not None else None
    for computer_id, member in tokens:
        if not await data_tokens.revoke(computer_id, member=member, workspace_revision=fence):
            raise RuntimeError("Could not record market-data token revocation")


async def _stop_work(
    workspace_id: str, holder_id: str, user_id: Optional[str], *, revision: int | None = None,
) -> bool:
    """Attempt both steps even if the first fails. Keep failures due for retry."""
    done = True
    try:
        await stop_turns_of_former_members(workspace_id, user_id, revision=revision)
    except Exception:
        logger.exception("[shared] stopping a former member's turns in %s failed", workspace_id)
        done = False
    try:
        await revoke_former_members_tokens(workspace_id, holder_id, user_id, revision=revision)
    except Exception:
        logger.exception("[shared] revoking a former member's data token in %s failed", workspace_id)
        done = False
    return done


async def _revoke_previews(workspace_id: str) -> bool:
    try:
        workspace = await workspace_db.get_workspace(workspace_id)
        if workspace and workspace.get("sandbox_id"):
            return await preview_capabilities.revoke(workspace["sandbox_id"])
    except Exception:
        logger.exception("[shared] revoking previews for %s failed", workspace_id)
        return False
    return True


async def end_access(workspace_id: str, holder_id: str, user_id: str) -> None:
    """End work and credentials after an account membership notice."""
    await _stop_work(workspace_id, holder_id, user_id)
    # The notice rotates CLI credentials once for both idle and active
    # computers. A second rotation here could revoke the new token.
    await _revoke_previews(workspace_id)


async def lost(row: SharedRow, user_id: str, *, retry_unknown: bool = False) -> bool | None:
    """None defers cleanup when a read failed. Account notices without a
    retry still refuse an unreadable account's team-only access."""
    try:
        reach = await verdict(shared_access(row.workspace_id, row.holder_id, user_id))
        if reach != "unknown":
            return reach == "not"
        if row.everyone or await db.get_member_role(row.workspace_id, user_id) is not None:
            return False
        return None if retry_unknown and row.team_ids else True
    except Exception:
        logger.warning("[shared] access check failed user=%s", user_id, exc_info=True)
        return None


async def end_access_of_unreached(row: SharedRow, removed: set[str] | None = None) -> bool:
    """A retry has only the workspace, so rediscover work under today's audience."""
    if row.everyone:
        return True
    ws = row.workspace_id
    if removed is None and not row.team_ids:
        # The SQL for each step excludes current listed members.
        done = await _stop_work(ws, row.holder_id, None, revision=row.access_revision)
        return await _revoke_previews(ws) and done

    people = removed if removed is not None else await db.unlisted_actors(ws, row.holder_id)
    done = True
    # A team removal can revoke a preview even when no one is running a turn.
    revoke = removed is None
    for user_id in people:
        gone = await lost(row, user_id, retry_unknown=True)
        if gone is None:
            done = False
        elif gone:
            revoke = True
            if not await _stop_work(ws, row.holder_id, user_id, revision=row.access_revision):
                done = False
    if revoke and not await _revoke_previews(ws):
        done = False
    return done


async def finish_cleanup(workspace_id: str, revision: int, removed: set[str] | None = None) -> None:
    """Cleanup failures must neither undo a committed save nor acknowledge its marker."""
    try:
        row = await db.get_shared_workspace(workspace_id)
        if row is None or row.access_revision != revision:
            return
        if await end_access_of_unreached(row, removed):
            await db.clear_cleanup(workspace_id, revision)
    except Exception:
        logger.exception("[shared] cleanup remains due for workspace %s", workspace_id)


class AccessCleanupSweeper(JitteredSweeper):
    name = "shared-workspace-cleanup"
    interval = 10.0

    async def sweep_once(self) -> None:
        pending = await db.claim_cleanup()
        await asyncio.gather(*(finish_cleanup(ws, revision) for ws, revision in pending))
        await _retry_rotations()


# Strong references to the checks in flight. Process-local by design: nothing
# reads this set as state, and a check lost with its process leaves the turn
# to its own refusal at the next request it makes.
_checks: set[asyncio.Task] = set()


def stop_shared_work_if_gone_soon(user_id: str, epoch: int | None) -> None:
    """After a notice that the user's organization changed, stop what they
    have running in shared workspaces they can no longer use, in the
    background: leaving the organization ends it as leaving the workspace
    does."""
    task = asyncio.create_task(
        stop_shared_work_if_gone(user_id, epoch), name=f"shared_gone_{user_id[:12]}"
    )
    _checks.add(task)
    task.add_done_callback(_checks.discard)


async def _notice_current(user_id: str, expected: int | None) -> bool:
    """A missing Redis answer does not mean a new notice superseded this one."""
    if expected is None:
        return await membership_epoch(user_id) is None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + cli_tokens.KIND.ttl.total_seconds()
    delay = 0.1
    while loop.time() < deadline:
        try:
            current = await membership_epoch(user_id)
        except Exception:
            current = None
        if current is not None:
            return current == expected
        await asyncio.sleep(delay)
        delay = min(5.0, delay * 2)
    logger.warning("[shared] membership epoch still unavailable user=%s", user_id)
    return False


# Account notices can arrive while Postgres is offline. Keep failed rotations
# in Redis until the copied token expires. A leased entry survives worker loss.
_ROTATIONS = "shared-workspaces:cli-rotations"
_CLAIM_ROTATIONS = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 16)
for _, item in ipairs(due) do redis.call('ZADD', KEYS[1], ARGV[2], item) end
return due
"""


async def _rotate_for_notice(
    user_id: str, standing: account.Standing, epoch: int | None,
    through: datetime, only: list[str] | None = None,
) -> list[str] | None:
    """Return failed computers, or None if discovery itself needs retry."""
    sent = standing.sent if standing.suspended else standing.account
    org = sent.org if sent else None
    try:
        computers = await db.shared_cli_computers_for(
            user_id, org.id if org else None, sent.team_ids if sent else (),
            departed_only=not standing.suspended,
        )
    except Exception:
        logger.exception("[shared] reading shared CLI credentials failed user=%s", user_id)
        return only
    failed = []
    for computer_id in computers:
        if only is not None and computer_id not in only:
            continue
        if not await _notice_current(user_id, epoch):
            return []
        try:
            await cli_tokens.rotate_shared(computer_id, through)
        except Exception:
            logger.exception("[shared] rotating CLI credential failed computer=%s", computer_id)
            failed.append(computer_id)
    return failed


async def _revoke_shared_cli(user_id: str, standing: account.Standing, epoch: int | None) -> None:
    # The mint sets expiry to issue time plus this fixed lifetime. Freeze
    # the upper bound before discovery, even if discovery itself fails.
    through = datetime.now(UTC) + cli_tokens.KIND.ttl
    failed = await _rotate_for_notice(user_id, standing, epoch, through)
    if failed == []:
        return
    deadline = through.timestamp()
    ticket = json.dumps([user_id, epoch, failed, deadline])
    if await _queue_rotation(ticket):
        return
    # Don't hold up preview or data-token cleanup when both stores fail.
    task = asyncio.create_task(_retry_locally(ticket, deadline))
    _checks.add(task)
    task.add_done_callback(_checks.discard)


async def _queue_rotation(ticket: str) -> bool:
    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        return False
    try:
        await cache.client.zadd(_ROTATIONS, {ticket: time.time()})
        await cache.client.expire(_ROTATIONS, int(cli_tokens.KIND.ttl.total_seconds()))
        return True
    except Exception:
        logger.warning("[shared] could not queue CLI rotation", exc_info=True)
        return False


async def _retry_locally(ticket: str, deadline: float) -> None:
    while time.time() < deadline:
        await asyncio.sleep(10)
        if await _queue_rotation(ticket) or await _retry_rotation(ticket):
            return


async def _retry_rotation(ticket: str | bytes) -> bool:
    user_id, epoch, only, deadline = json.loads(ticket)
    if deadline <= time.time():
        return True
    try:
        # An unreadable epoch must not keep the shared sweeper from its
        # other jobs. Leave the ticket for the next lease instead.
        async with asyncio.timeout(10):
            current = await membership_epoch(user_id)
            if current is None and epoch is not None:
                return False
            if current != epoch:
                return True
            standing = await account.read_standing(user_id, unknown_on_cache_error=True)
            if standing.account is None and not standing.suspended:
                return False
            through = datetime.fromtimestamp(deadline, UTC)
            failed = await _rotate_for_notice(user_id, standing, epoch, through, only)
            if failed == []:
                return True
            if failed is None or failed == only:
                return False
            # Replace a partially paid ticket before acknowledging it. If
            # the worker dies between the two, both have the same cutoff.
            return await _queue_rotation(json.dumps([user_id, epoch, failed, deadline]))
    except Exception:
        logger.warning("[shared] CLI rotation still due user=%s", user_id, exc_info=True)
        return False


async def _retry_rotations() -> None:
    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        return
    redis = cache.client
    now = time.time()
    due = await redis.eval(_CLAIM_ROTATIONS, 1, _ROTATIONS, now, now + 60)
    done = await asyncio.gather(*(_retry_rotation(ticket) for ticket in due))
    finished = [ticket for ticket, ok in zip(due, done) if ok]
    if finished:
        await redis.zrem(_ROTATIONS, *finished)


async def stop_shared_work_if_gone(user_id: str, epoch: int | None) -> None:
    """:func:`end_access` for each shared workspace where ``user_id`` has
    work or a token and that they no longer reach (left its team, or the
    organization). A suspended account's turns are its suspension's to
    stop, marked as such, so for it only the tokens go: the holder's
    computer is not the account's own, and the suspension's stop leaves it."""
    try:
        standing = await account.read_standing(user_id, unknown_on_cache_error=True)
        # A newer notice owns cleanup. Recheck after each lookup, too:
        # reinstatement can arrive while the list of computers is in flight.
        if not await _notice_current(user_id, epoch):
            return
        if standing.suspended:
            # Revoking the data token clears its last sender, which the CLI
            # lookup can need when the account has lost its team roster.
            try:
                await _revoke_shared_cli(user_id, standing, epoch)
            finally:
                for _, _, computer_id in await shared_computers_minting_as(user_id):
                    if not await _notice_current(user_id, epoch):
                        break
                    await data_tokens.revoke(computer_id, member=user_id)
            return

        # A completed turn can leave a copied CLI token even when the
        # member has no market-data seat or active work on this computer.
        (turns, tasks), tokens, commands, _ = await asyncio.gather(
            running_work(None, user_id),
            shared_computers_minting_as(user_id),
            db.workspaces_running_commands_of(user_id),
            _revoke_shared_cli(user_id, standing, epoch),
        )
    except Exception:
        logger.warning("[shared] reading shared work failed user=%s", user_id, exc_info=True)
        return
    places = {w for w, _, _ in tokens} | {r["workspace_id"] for r in turns + tasks} | set(commands)
    for workspace_id in sorted(places):
        row = await db.get_shared_workspace(workspace_id)
        if row is None or not await lost(row, user_id):
            continue
        if not await _notice_current(user_id, epoch):
            return
        await end_access(row.workspace_id, row.holder_id, user_id)


async def stop_target(
    thread_id: str, run_id: Optional[str], user_id: str
) -> tuple[Optional[str], Stopper]:
    """The run a stop in a shared workspace's thread is for (the thread's
    active one when none is named, else the one that waits for its computer), and who stops it: another member's turn
    is stopped as a member's stop, whose queued messages stay its sender's
    rather than coming back to the member who stopped it. Named here so the
    stop is the run read."""
    if run_id:
        run = await tl_db.get_run(run_id)
    else:
        run = await tl_db.get_active_run(thread_id) or await rr_db.waiting_run(thread_id)
    if run is None or str(run.get("conversation_thread_id")) != thread_id:
        return run_id, "user"
    stopper: Stopper = "member" if run.get("user_id") != user_id else "user"
    return str(run["conversation_response_id"]), stopper


async def another_member_detail(running_user_id: str | None, *, waiting: bool = False) -> dict:
    """The conflict for a send into a shared workspace's thread whose turn
    another member sent and is still theirs: running, where steering it would
    put this sender's request on that member's seat, or ``waiting`` on a
    question or approval only they answer. Names the member, for the composer
    to say who."""
    from src.server.database.user import names_of

    name = (await names_of([running_user_id])).get(running_user_id) if running_user_id else None
    message = (
        f"Waiting for {name or 'another member'} to answer. "
        "You can send when their turn finishes."
        if waiting
        else f"{name or 'Another member'}'s turn is running in this thread. "
        "You can send when it ends."
    )
    return {
        "code": "another_member",
        "message": message,
        "member": {"user_id": running_user_id, "name": name},
    }


def _not_yours(message: str) -> HTTPException:
    return HTTPException(
        status_code=403, detail={"type": "another_members_turn", "message": message}
    )


def refuse_crossing_workspaces(
    thread_meta: Optional[dict[str, Any]], workspace_id: str, owner_id: str
) -> None:
    """Refuse a send that runs an existing thread in a workspace other than
    its own when either side is shared: a shared thread run on a member's own
    computer would put their personal tools and secrets under every member's
    messages, and a personal thread run on the shared computer would load its
    history there. A personal pair keeps whatever it did before (a former
    Home row, for one)."""
    if thread_meta is None or str(thread_meta["workspace_id"]) == workspace_id:
        return
    if is_holder(thread_meta["user_id"]) or is_holder(owner_id):
        raise HTTPException(
            status_code=400,
            detail={
                "type": "thread_in_another_workspace",
                "message": "This thread is in another workspace. Send it "
                "without a workspace_id, or with its own.",
            },
        )


async def refuse_others_turns(
    thread_id: str, request: Any, user_id: str, *, replaced: Optional[int]
) -> None:
    """In a shared workspace's thread, an edit, regenerate or fork from turn
    n replaces every turn from n on, so it is the sender's only when every
    one of those turns is theirs; and a paused turn is answered by the
    member whose turn it is, who alone may send while it waits.

    ``replaced`` is the first turn the request leaves off the branch, None
    when it only adds to it. The caller reads it off the branch
    (``first_turn_replaced``), so a run from an earlier checkpoint (a send
    naming one, a retry or a replay) is held to the same rule as an edit."""
    if replaced is not None and await senders.others_turns_from(thread_id, replaced, user_id):
        raise _not_yours(
            "Another member sent a turn from here on, so it can't be edited "
            "or regenerated. Send a new message instead."
        )
    if request.hitl_response and await senders.latest_turn_sender(thread_id) != user_id:
        raise _not_yours("Only the member whose turn this is can answer it.")
    if not request.hitl_response:
        # A new message would end the pause unanswered and take the thread
        # from them, so it waits as it would behind their running turn.
        paused = await senders.paused_turn_sender(thread_id)
        if paused is not None and paused != user_id:
            raise HTTPException(
                status_code=409, detail=await another_member_detail(paused, waiting=True)
            )


async def refuse_others_retry(run_id: str, user_id: str) -> None:
    """A retry runs a turn again as its sender; only that sender may."""
    if await senders.run_sender(run_id) != user_id:
        raise _not_yours("Only the member who sent this turn can retry it.")


async def refuse_others_review(thread_id: str, turn_index: int, user_id: str) -> None:
    """In a shared workspace's thread, a human review is asked for only by
    the member who sent the turn: it is a refund request for a turn they
    paid for, and their agreement that the team reads the conversation.
    Any member may still rate the turn."""
    if await senders.turn_sender(thread_id, turn_index) != user_id:
        raise _not_yours("Only the member who sent this turn can ask for a human review of it.")


async def refuse_others_task(thread_id: str, task_id: str, user_id: str) -> None:
    """In a shared workspace's thread, a running subagent task is instructed
    only by the member whose turn launched it: a message to it is a steer
    into their work, on their seat. A task not running is left to the
    steer's own answer."""
    run = await sr_db.get_active_task_run(thread_id, task_id)
    if run is not None and run.get("user_id") not in (None, user_id):
        raise HTTPException(
            status_code=403,
            detail={
                "type": "another_members_task",
                "message": "This task is part of another member's turn. Only they can instruct it.",
            },
        )
