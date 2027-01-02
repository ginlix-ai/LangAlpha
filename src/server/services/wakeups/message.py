"""What a wakeup's notice says: the line it adds to a ``<wakeup>`` block, and
the WakeNotice the reader is shown.

A wake turn's own message and a running turn's steering message carry the
same lines. Each is worded by `wake_line` from the notice alone, built off
the row as it stands when the notice is shown, so a series check reports the
skips counted until then and the line cannot say what the reader is not
shown. The WakeNotice rides the wake turn's query metadata or the steering
entry, enough for the UI to draw the row without reading the wakeup back.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from src.server.database.wakeups.contract import as_datetime, check_of
from src.tools.wakeups import kinds
from src.server.contracts.wakeup_clock import clock, zone_name, zone_of
from src.tools.wakeups.describe import check_lines, schedule_of
from src.tools.wakeups.kinds import NoticeDetail
from src.tools.wakeups.wording import (
    BUILD_WAKE_LINES,
    WAKE_LABEL_PREFIX,
    WAKE_LINES,
)

logger = logging.getLogger(__name__)

_LOG = "[Wakeups]"

# How long a kind may read what its line needs (a lapse reminder's price),
# which is worth less than the notice on time.
_QUOTE_TIMEOUT = 5.0


def _iso(at: Optional[datetime]) -> Optional[str]:
    return at.isoformat() if at else None


def _running_handler(kind: Any) -> Optional[kinds.WakeupKind]:
    """The handler of a pack kind whose pack runs here. A notice of a kind
    whose pack does not run runs none of the pack's code, its quote read
    included: the base's own words say what fired and when."""
    kind = str(kind or "")
    return kinds.handler(kind) if kinds.runs(kind) else None


@dataclass(frozen=True)
class WakeNotice:
    wakeup_id: str
    short_id: Optional[str]
    label: Optional[str]
    kind: Optional[str]
    notice: str
    seq: int
    total: int
    last: bool
    skipped: int
    fired_at: Optional[datetime]
    timezone: Optional[str]
    cron: Optional[str]
    #: A pack kind's part of the notice, sent under the kind's own key.
    detail: Optional[NoticeDetail]
    #: When it was set, and a series' next slot; the line reads both. Not sent.
    set_at: Optional[datetime] = None
    next_at: Optional[datetime] = None
    #: How the look before it came out (its ``state``); None for a wakeup with
    #: no check. What it found is in the line alone.
    check: Optional[dict[str, Any]] = None

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "wakeup_id": self.wakeup_id,
            "short_id": self.short_id,
            "label": self.label,
            "kind": self.kind,
            "notice": self.notice,
            "seq": self.seq,
            "total": self.total,
            "last": self.last,
            "skipped": self.skipped,
            "fired_at": _iso(self.fired_at),
            "timezone": self.timezone,
            "cron": self.cron,
            "check": self.check,
        }
        # A key per pack kind on disk, in its fixed order, so the reader finds
        # every kind's key whichever one fired.
        for kind in kinds.pack_kinds():
            out[kind] = (
                self.detail.to_json() if self.detail is not None and self.kind == kind else None
            )
        return out


def _fired_at(row: Mapping[str, Any], notice: str, seq: int) -> Optional[datetime]:
    """When the notice's event happened: the slot it was scheduled for, since
    a late sweep fires a slot after its time and the turn's own clock row
    says when it arrived; the trade for a price; the observation for an
    order; the claim for a lapse reminder."""
    kind = row.get("kind")
    if kind in ("at", "cron"):
        schedule = row.get("schedule") or []
        if 0 < seq <= len(schedule):
            return as_datetime(schedule[seq - 1])
        return as_datetime(row.get("last_fired_at"))
    if notice == "lapse":
        return as_datetime(row.get("warned_at"))
    return as_datetime(row.get("last_fired_at"))


def notice_payload(row: Mapping[str, Any], notice: str, seq: int) -> WakeNotice:
    """One notice as the reader is shown it: a wake turn's
    ``metadata.wakeup.notices[]`` and a running turn's ``steering_delivered``
    entry, sent as its `WakeNotice.to_json`. A pack kind's part comes from
    its handler."""
    kind = row.get("kind")
    timed = kind in ("at", "cron")
    total = len(row.get("schedule") or []) if timed else max(1, seq)
    # The slots consumed after this fire while it waited to reach the agent,
    # all skipped but a series' last, which fires behind it and carries none.
    skipped = 0
    if kind == "cron" and notice == "fire":
        later_fire = int(row.get("last_fired_seq") or 0) > seq
        skipped = max(0, int(row.get("fires_done") or 0) - seq - (1 if later_fire else 0))
    zone = row.get("timezone")
    detail = None
    handler = _running_handler(kind)
    if handler is not None and handler.notice is not None:
        detail = handler.notice(row, notice)
        if not zone and detail.timezone:
            zone = detail.timezone
    schedule = schedule_of(row)
    # The next check is past the slots skipped while this one waited, or it
    # would name a time already gone.
    upcoming = seq + skipped
    found = check_of(row, seq) if notice == "fire" else None
    return WakeNotice(
        wakeup_id=str(row.get("wakeup_id")),
        short_id=row.get("short_id"),
        label=row.get("label"),
        kind=kind,
        notice=notice,
        seq=seq,
        total=total,
        last=(seq >= total) if timed else notice == "fire" and row.get("status") != "armed",
        skipped=skipped,
        fired_at=_fired_at(row, notice, seq),
        timezone=zone,
        cron=row.get("cron"),
        detail=detail,
        set_at=as_datetime(row.get("created_at")),
        next_at=schedule[upcoming] if upcoming < len(schedule) else None,
        check={"state": found["state"]} if found else None,
    )


def wake_line(notice: WakeNotice, *, prefetched: Any = None, user_tz: str = "UTC") -> str:
    """The one line a notice adds to a ``<wakeup>`` block. ``prefetched`` is
    what the kind read for it first (``WakeupKind.prefetch``).

    Times print on the wakeup's own clock, so a user elsewhere reads the same
    hour the agent wrote the schedule in.
    """
    templates = {**WAKE_LINES, **BUILD_WAKE_LINES}
    label = notice.label
    prefix = WAKE_LABEL_PREFIX.format(label=label) if label else ""
    created = notice.set_at
    now = datetime.now(timezone.utc)
    zone = zone_of(notice.timezone, user_tz)
    fired_at = notice.fired_at or now
    fire_time = clock(fired_at, zone, fired_at)

    if notice.kind in ("at", "cron"):
        set_time = clock(created, zone, fired_at) if created else fire_time
        if notice.kind == "at":
            return prefix + templates["time"].format(fire_time=fire_time, set_time=set_time)
        fields = {
            "n": notice.seq,
            "total": notice.total,
            "label_paren": f" ({label})" if label else "",
            "set_time": set_time,
            "cron": notice.cron,
            "timezone": zone_name(zone),
        }
        if notice.last:
            line = templates["series_last"].format(**fields)
        else:
            nxt = notice.next_at
            next_time = clock(nxt, zone, fired_at) if nxt else "an unknown time"
            line = templates["series"].format(next_time=next_time, **fields)
        if notice.skipped > 0:
            key = "series_skipped_one" if notice.skipped == 1 else "series_skipped"
            line += templates[key].format(skipped=notice.skipped)
        return line

    handler = _running_handler(notice.kind)
    if handler is not None and handler.wake_line is not None and notice.detail is not None:
        return prefix + handler.wake_line(notice, prefetched, user_tz)
    # A kind no running pack words: say what fired and when, and no more.
    what = "fired" if notice.notice == "fire" else f"sent a {notice.notice} notice"
    return prefix + f"Your {notice.kind} wakeup {what} at {fire_time}."


def check_still_fails(notices: Iterable[Mapping[str, Any]]) -> bool:
    """Whether one of ``notices`` reports a failed check that will run again."""
    return any((n.get("check") or {}).get("state") == "failed" and not n.get("last") for n in notices)


async def user_timezone(user_id: str) -> str:
    from src.server.database.automation import get_user_timezone

    try:
        return await get_user_timezone(user_id) or "UTC"
    except Exception:
        logger.debug(f"{_LOG} user timezone read failed", exc_info=True)
        return "UTC"


async def render_notice(
    row: Mapping[str, Any],
    notice: str,
    seq: int,
    *,
    user_tz: Optional[str] = None,
    quote_timeout: float = _QUOTE_TIMEOUT,
    plan_hold: Optional[Mapping[str, Any]] = None,
) -> tuple[str, dict[str, Any]]:
    """The notice's line and its WakeNotice. ``user_tz`` saves a read when
    the caller renders several of one user's notices. A notice held until
    the Claude plan reset (``plan_hold``) says when it was due, unless the
    plan still holds back the credential and model that held it: the turn
    then runs on usage credits or another model, not after a reset."""
    user_id = str(row.get("user_id") or "")
    if user_tz is None:
        user_tz = await user_timezone(user_id)
    wake = notice_payload(row, notice, seq)
    prefetched = None
    handler = _running_handler(row.get("kind"))
    if handler is not None and handler.prefetch is not None:
        prefetched = await handler.prefetch(row, notice, user_id, timeout=quote_timeout)
    line = wake_line(wake, prefetched=prefetched, user_tz=user_tz)
    if (
        plan_hold
        and (waited := plan_waited_line(wake, plan_hold, user_tz=user_tz, row=row))
        and not await _plan_still_holds(user_id, plan_hold)
    ):
        line = f"{line} {waited}"
    if notice == "fire":
        line = "\n".join([line, *check_lines(row, seq, user_tz)])
    return line, wake.to_json()


async def _plan_still_holds(user_id: str, plan_hold: Mapping[str, Any]) -> bool:
    from src.server.services.llm.claude_code import plan_still_holds

    credential, model_id = plan_hold.get("credential"), plan_hold.get("model_id")
    if not credential or not model_id:
        return False
    return await plan_still_holds(model_id, user_id, credential)


def plan_waited_line(
    notice: WakeNotice, plan_hold: Mapping[str, Any], *, user_tz: str, row: Mapping[str, Any]
) -> Optional[str]:
    """When a notice the Claude plan held was due and when it ran, on the
    clock its own line reads (its kind's ``zone`` of ``row``, else the
    notice's); None where it runs before the hold's end, in a turn the plan's
    limit did not hold back (another model's, or one on usage credits)."""
    from src.server.services.llm.claude_code import PLAN_WINDOW_WORDS

    now = datetime.now(timezone.utc)
    if (reset := as_datetime(plan_hold.get("reset_at"))) is not None and now < reset:
        return None
    due = notice.fired_at or now
    handler = _running_handler(notice.kind)
    zone = handler.zone(row, due) if handler is not None and handler.zone is not None else None
    if zone is None:
        zone = zone_of(notice.timezone, user_tz)
    fields = {"due": clock(due, zone, now), "ran": clock(now, zone, now)}
    window = PLAN_WINDOW_WORDS.get(plan_hold.get("window") or "")
    if window is None:
        return BUILD_WAKE_LINES["plan_waited_unnamed"].format(**fields)
    return WAKE_LINES["plan_waited"].format(window=window, **fields)
