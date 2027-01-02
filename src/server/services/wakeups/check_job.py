"""Taking a wakeup's look when its slot comes due, and deciding on it.

A timer with a ``check_spec`` enqueues a ``wakeup_check`` job where another
enqueues its notice. The executor here takes the look (``checks/look.py``) with
no turn open, charges it to the thread as a turn's calls are, and settles the
slot (``fire.settle_check``): a clear no is logged and nobody is woken, and
anything else enqueues the notice, which is delivered as any other
(``delivery.py``) and says what the look found.

It wakes the thread when the look says so or cannot tell, on a series' last
slot, whose notice says it was the last, and on a failure that is the
wakeup's first look or follows another: one failed look among good ones is
only logged.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from src.server.services.checks.checker import own_model, refusal_text
from src.server.services.checks.computer import Where, thread_folder
from src.server.services.checks.look import Verdict, look

if TYPE_CHECKING:
    from src.server.database.wakeups.contract import CancelledBy
    from src.server.services.shared_workspaces.turn import TurnIdentity

logger = logging.getLogger(__name__)

_LOG = "[Wakeups]"

#: The checks' mark on the usage rows they are charged on.
USAGE_VERB = "wakeup_check"

# How often a running look renews its claim and asks whether its wakeup was
# cancelled, which stops it.
_BEAT_S = 10.0
# How much of what a look found is kept: enough to act on where it wakes the
# thread, a line for the log where it does not.
_NOTE_CHARS = {True: 4000, False: 500}


def wakes(verdict: Verdict, log: Sequence[Mapping[str, Any]], *, last: bool) -> bool:
    """Whether ``verdict`` starts a turn, ``log`` being the looks before it."""
    if verdict.state == "failed":
        return last or not log or log[-1]["state"] == "failed"
    return last or verdict.state != "quiet"


async def execute_check(job: dict) -> None:
    from src.server.database import conversation as conv_db
    from src.server.database.wakeups.contract import SPENT, check_of
    from src.server.database.wakeups.read import get_wakeup
    from src.server.ports.outbox import only_waits_now
    from src.server.services.wakeups.cancel import end_wakeup

    payload = job["payload"]
    wakeup_id, seq = str(payload["wakeup_id"]), int(payload["seq"])
    row = await get_wakeup(wakeup_id)
    if row is None or row["status"] == "cancelled" or check_of(row, seq) is not None:
        return
    if row["stop_reason"] == SPENT:
        # Another look took the last wake the series had.
        return
    user_id = str(payload["user_id"])
    thread = await conv_db.get_thread_by_id(str(row["conversation_thread_id"]))
    if not thread:
        return
    if why := await _over(thread, user_id):
        await end_wakeup(str(thread["conversation_thread_id"]), wakeup_id, why)
        return

    only_waits_now()
    log = list(row.get("check_log") or ())
    looking = asyncio.create_task(_look(row, seq, log, thread, user_id))
    began = time.monotonic()
    try:
        while not (await asyncio.wait({looking}, timeout=_BEAT_S))[0]:
            if not await _still_wanted(job, wakeup_id):
                return
        verdict = looking.result()
    finally:
        if not looking.done():
            looking.cancel()
            await asyncio.wait({looking})
    logger.info(f"{_LOG} check {seq} of {wakeup_id} read {verdict.state} in {time.monotonic() - began:.1f}s")
    await _settle(row, seq, verdict)


async def _over(thread: Mapping[str, Any], user_id: str) -> CancelledBy | None:
    """What ends the wakeups here, as delivery judges it, asked before a look
    spends or runs anything: a look is no request of the user's, so nothing
    else asks whether they still reach the thread and its computer."""
    from src.server.database import workspace as ws_db
    from src.server.services.features import user_feature_enabled
    from src.server.services.shared_workspaces.access import thread_access

    if thread.get("archived_at") is not None:
        return "archive"
    # A deleted workspace keeps its threads.
    if await ws_db.get_workspace(str(thread["workspace_id"])) is None:
        return "workspace"
    if not await user_feature_enabled(user_id, "wakeups"):
        return "disabled"
    try:
        await thread_access(str(thread["conversation_thread_id"]), user_id)
    except HTTPException as e:
        if e.status_code not in (403, 404):
            raise
        logger.info(f"{_LOG} {user_id} no longer reaches thread {thread['conversation_thread_id']}; ending a check")
        return "disabled"
    return None


async def _still_wanted(job: dict, wakeup_id: str) -> bool:
    """Keep the claim, and say whether the wakeup still stands. Raises when
    the claim ran out: returned from, the job would be closed with its slot
    answered by nobody, where a raise leaves it to be claimed again, or to
    the worker that has it."""
    from src.server.database.runs import outbox as outbox_db
    from src.server.database.wakeups.read import get_wakeup
    from src.server.ports.outbox import LEASE_SECONDS

    if not await outbox_db.extend_job_lease(
        str(job["hook_outbox_id"]), LEASE_SECONDS, attempts=job["attempts"]
    ):
        raise RuntimeError("the claim on this check ran out")
    row = await get_wakeup(wakeup_id)
    return row is not None and row["status"] != "cancelled"


async def _look(
    row: Mapping[str, Any], seq: int, log: Sequence[Mapping[str, Any]], thread: Mapping[str, Any], user_id: str
) -> Verdict:
    from src.server.services.agent_profiles import read_thread_scope
    from src.server.services.persistence.between_turns import charged
    from src.server.services.shared_workspaces.turn import TurnIdentity
    from src.server.services.thread_agent import thread_route

    thread_id = str(thread["conversation_thread_id"])
    _, route = await thread_route(thread_id, user_id)
    identity = await TurnIdentity.of(user_id, route.owner_id)
    if why := await _refused(identity, user_id, row["check_spec"]):
        # Not a quiet slot, since nobody looked. The wake meets the same gate,
        # which holds its notice for the thread's next turn.
        return Verdict("not_run", why)
    where = Where(
        workspace_id=str(thread["workspace_id"]), folder=thread_folder(thread_id, str(row["short_id"])),
        owner_id=str(route.owner_id or user_id), look=f"{row['wakeup_id']}:{seq}", shared=identity.shared, thread_id=thread_id,
    )
    # A bot's check goes no further than its own turns.
    scope = await read_thread_scope(thread_id)
    with scope.bound():
        async with charged(thread_id, user_id, verb=USAGE_VERB):
            return await look(row["check_spec"], log, where, user_id)


async def _refused(identity: TurnIdentity, user_id: str, spec: Mapping[str, Any]) -> str | None:
    """Why the account may not spend on the look ``spec`` now, or None: the
    gates a turn of the user's passes, asked about the model it runs on."""
    from src.server.dependencies.usage_limits import enforce_credit_limit
    from src.server.services.account import own_access, read_standing

    try:
        (await read_standing(user_id)).refuse_if_suspended()
        own = await own_model(spec, user_id, shared=identity.shared)
        if own is None:
            own = (await own_access(user_id)).any
        await enforce_credit_limit(identity.recorded_as, byok=own)
    except HTTPException as e:
        if e.status_code >= 500:
            # Nobody answered, which is no refusal: the job tries again.
            raise
        return refusal_text(e)
    return None


async def _settle(row: Mapping[str, Any], seq: int, verdict: Verdict) -> None:
    from src.server.database.wakeups.fire import settle_check
    from src.server.ports.outbox import nudge

    woke = wakes(verdict, row.get("check_log") or (), last=row["kind"] == "cron" and seq >= len(row["schedule"]))
    cap = _NOTE_CHARS[woke]
    note = verdict.note if len(verdict.note) <= cap else verdict.note[: cap - 1].rstrip() + "…"
    entry = {
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "state": verdict.state,
        "note": note,
        "woke": woke,
    }
    if await settle_check(str(row["wakeup_id"]), seq, entry) and woke:
        logger.info(f"{_LOG} check {seq} of {row['wakeup_id']} wakes thread {row['conversation_thread_id']}")
        nudge()


async def settle_dead_checks() -> int:
    """Answer for the slots whose job ran out of attempts on errors of ours,
    which nothing else would, as for any look that failed. How many."""
    from src.server.database.wakeups.fire import dead_checks

    dead = await dead_checks()
    for row in dead:
        await _settle(row, row["seq"], Verdict("failed", "it could not be run"))
    return len(dead)


def register_check_executor() -> None:
    from src.server.database.wakeups.contract import CHECK_HOOK_TYPE
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor(CHECK_HOOK_TYPE, execute_check)
