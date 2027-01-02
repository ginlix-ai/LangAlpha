"""A thread's wakeups in the web's shape, the Status panel's and the chip's.

The state shown is what the user can still do about a wakeup, so it reads
past storage in two places. A wakeup past its window shows closed before the
sweep gets to it, as the cancel already treats it. And a fired wakeup whose
notice the agent has not read shows ``held`` (or ``held_usage``, waiting on
usage) rather than fired, since the agent has not acted on it yet and it can
still be called back; ``held_plan`` where it waits for the Claude plan to
reset.

A pack kind adds its own fields and what it reads beside an armed row
(``src.tools.wakeups.kinds``), and may list older rows of its own beside
the wakeups.
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pydantic import ValidationError

from src.server.database.automation import get_user_timezone
from src.server.database.wakeups import read as wakeups_read
from src.server.database.wakeups.cancel import cancel_decision, past_window
from src.server.database.wakeups.contract import being_checked, plan_reset_of
from src.server.models.wakeup import WakeupCheckOut, WakeupOut, WakeupsResponse
from src.tools.wakeups import kinds
from src.tools.wakeups.describe import check_kind

logger = logging.getLogger(__name__)

# How long an ended wakeup stays in the listing.
ENDED_WINDOW = timedelta(hours=24)
# How long the listing waits on what the kinds read beside their rows (a
# price off the market). They are optional, and every read and every cancel's
# answer waits on them, so a slow vendor lists the wakeups without them
# rather than holding them.
READ_TIMEOUT_S = 2.0


def _state(row: Dict[str, Any], now: datetime) -> str:
    status = row["status"]
    if status == "cancelled":
        return "cancelled"
    if being_checked(row):
        return "checking"
    if row["last_fired_seq"] > row["delivered_seq"]:
        # Held after its wake was refused, and not since taken by a turn.
        waiting = row.get("notice_waiting") and not row.get("notice_too_late")
        if waiting and row.get("notice_plan_hold"):
            return "held_plan"
        return "held_usage" if waiting else "held"
    if status == "armed" and past_window(row, now):
        status = "expired"
    if status == "expired":
        handler = kinds.handler(row["kind"])
        return handler.expired_state if handler is not None else "expired"
    return status


def _check(row: Dict[str, Any]) -> Optional[WakeupCheckOut]:
    if not (spec := row.get("check_spec")):
        return None
    kind = check_kind(spec)
    return WakeupCheckOut(
        kind=kind,
        target=spec[kind],
        script=spec.get("script") if kind == "agent" else None,
        steps=spec.get("steps"),
        data=spec.get("data") or [],
        model=spec.get("model"),
        looks=list(reversed(row.get("check_log") or [])),
    )


def _cancellable(row: Dict[str, Any], now: datetime) -> bool:
    """Whether the user's cancel would still end it or call its notice
    back, as the cancel itself decides."""
    late = bool(row.get("notice_too_late"))
    return cancel_decision(row, late=late, forced=False, now=now) in (
        "cancelled",
        "cancelled_in_flight",
    )


def wakeup_out(row: Dict[str, Any], now: datetime, reading: Any = None) -> WakeupOut:
    """``row`` as listed, with its kind's own fields; ``reading`` is what the
    kind read beside it, None when nothing was."""
    kind = row["kind"]
    schedule = row.get("schedule") or []
    timed = kind in kinds.BASE_KINDS
    state = _state(row, now)
    handler = kinds.handler(kind)
    extra = handler.out(row, reading) if handler is not None and handler.out is not None else {}
    return WakeupOut(
        wakeup_id=row["wakeup_id"],
        short_id=row["short_id"],
        label=row.get("label"),
        kind=kind,
        state=state,
        timezone=row.get("timezone"),
        cron=row.get("cron"),
        at=schedule[0] if kind == "at" and schedule else None,
        until=row.get("until_at"),
        next_fire_at=row.get("next_fire_at") if row["status"] == "armed" else None,
        fires_done=row["fires_done"],
        fires_total=len(schedule) if timed else 1,
        ends_at=(schedule[-1] if schedule else None) if timed else row.get("expires_at"),
        expires_at=row.get("expires_at"),
        fired_at=row.get("last_fired_at"),
        plan_reset_at=plan_reset_of(row.get("notice_plan_hold")) if state == "held_plan" else None,
        cancellable=_cancellable(row, now),
        check=_check(row),
        created_at=row["created_at"],
        **extra,
    )


def _listed(row: Dict[str, Any], now: datetime, reading: Any) -> Optional[WakeupOut]:
    """A row of a kind nothing on disk knows lists with the base fields when
    the listing's shape takes its kind, and is left out when it does not,
    rather than failing every other row with it."""
    kind = row["kind"]
    if kind in kinds.BASE_KINDS or kinds.handler(kind) is not None:
        return wakeup_out(row, now, reading)
    try:
        return wakeup_out(row, now, reading)
    except ValidationError:
        logger.warning(
            "[Wakeups] not listing a wakeup of an unknown kind wakeup_id=%s kind=%r",
            row.get("wakeup_id"),
            kind,
        )
        return None


async def _readings(rows: List[Dict[str, Any]], user_id: str, now: datetime) -> Dict[str, Any]:
    """What each running kind reads beside its armed rows, by wakeup id."""
    batches = []
    for kind in kinds.pack_kinds():
        handler = kinds.handler(kind)
        if handler is None or handler.readings is None or not kinds.runs(kind):
            continue
        batch = [r for r in rows if r.get("kind") == kind]
        batches.append(handler.readings(batch, user_id, now, within=READ_TIMEOUT_S))
    readings: Dict[str, Any] = {}
    for got in await asyncio.gather(*batches):
        readings.update(got)
    return readings


async def _legacy(thread_id: str, now: datetime) -> List[WakeupOut]:
    """Every kind's older rows on the thread, in the order they were set."""
    listed = await asyncio.gather(*(legacy.list(thread_id, now) for legacy in kinds.legacies()))
    return sorted((w for rows in listed for w in rows), key=lambda w: w.created_at)


async def thread_wakeups(thread_id: str, user_id: str) -> List[WakeupOut]:
    """Open wakeups in the order they were set, then what ended in the last
    day, newest first, each list with the kinds' older rows after the new. An
    armed row carries what its kind reads beside it (a price wakeup the price
    the monitor reads and the level it fires at), read as *user_id*; without
    it the row still lists, and still cancels."""
    now = datetime.now(timezone.utc)
    rows = await wakeups_read.list_thread_wakeups(
        thread_id, ended_since=now - ENDED_WINDOW
    )
    readings, old_out = await asyncio.gather(
        _readings([r for r in rows if r.get("status") == "armed"], user_id, now),
        _legacy(thread_id, now),
    )
    listed = [(_listed(r, now, readings.get(str(r["wakeup_id"]))), r) for r in rows]
    listed = [(w, r) for w, r in listed if w is not None]
    old_open = [w for w in old_out if w.cancellable]
    old_ended = [w for w in reversed(old_out) if not w.cancellable]
    open_new = [w for w, r in listed if r.get("is_open")]
    ended_new = [w for w, r in listed if not r.get("is_open")]
    return open_new + old_open + ended_new + old_ended


async def thread_wakeups_response(thread_id: str, user_id: str) -> WakeupsResponse:
    try:
        user_tz = await get_user_timezone(user_id)
    except Exception:
        logger.debug("[Wakeups] user timezone read failed", exc_info=True)
        user_tz = None
    return WakeupsResponse(
        thread_id=thread_id,
        user_timezone=user_tz,
        wakeups=await thread_wakeups(thread_id, user_id),
    )
