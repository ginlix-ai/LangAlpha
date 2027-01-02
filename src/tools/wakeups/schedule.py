"""Validation and arithmetic for `schedule_wakeup` entries, with no I/O.

Everything a confirmation says back (the fire times, the stop reason) is
computed here from the entry as written, because the confirmation exists so a
wrong timezone, day or count shows before anything fires; ``wakeup_clock``
reads it back. The fire schedule is computed once at set and stored, so
nothing here runs at fire time.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cache
from typing import Any, Literal, NamedTuple, Optional, Sequence
from zoneinfo import ZoneInfo, available_timezones

from croniter import croniter
from pydantic import ValidationError

from src.server.database.wakeups.arm import WakeupSpec
from src.server.services.checks import STEPS_DEFAULT
from src.server.models.automation import _refuse_misread_cron
from src.server.contracts.wakeup_clock import Zone, clock, user_zone_of, utc, zone_name
from src.tools.wakeups.describe import quoted_line
# Read here under these names by the tool and the server.
from src.tools.wakeups.kinds import BASE_KINDS as BASE_KINDS
from src.tools.wakeups.kinds import handler
from src.tools.wakeups.kinds import offered as kinds
from src.tools.wakeups.models import LABEL_MAX, trigger_model
from src.tools.wakeups.wording import (
    BUILD_TOOL_RESULTS,
    TEMPLATES,
    refused_one_of,
    trigger_not_object,
    unknown_field_other,
)

MAX_PENDING = 20
MIN_LEAD = timedelta(minutes=1)
HORIZON = timedelta(days=7)
MIN_CRON_GAP = timedelta(minutes=5)
MAX_FIRES = 24
MAX_LOOKS = 100  # of a series with a check, which mostly wakes nobody
MAX_CRON_CHARS = 120  # the column's width

# Names a model reaches for when it wants to describe a wakeup; each gets the
# "name a wakeup with label" correction rather than the generic list.
_NAME_LIKE = frozenset(
    {
        "name",
        "description",
        "desc",
        "note",
        "notes",
        "reason",
        "message",
        "purpose",
        "memo",
        "comment",
    }
)
_ABBREV = re.compile(r"[A-Z]{2,5}(\d{1,2}[A-Z]{2,4})?")


class Refused(Exception):
    """An entry that cannot be set: the refusal lines, and the label the
    entry is named by when several were sent."""

    def __init__(self, *lines: str, label: Optional[str] = None) -> None:
        super().__init__(*lines)
        self.lines = list(lines)
        self.label = label


@cache
def _iana_names() -> frozenset[str]:
    return frozenset(available_timezones())


def resolve_tz(name: Optional[str], user_tz: str) -> ZoneInfo:
    """The zone an entry is read in.

    UTC or an Area/City name. A bare abbreviation (EST) is refused because
    zoneinfo reads it as a fixed offset that ignores daylight saving.
    """
    if name is None:
        zone = user_zone_of(user_tz)
        return zone if isinstance(zone, ZoneInfo) else ZoneInfo("UTC")
    s = name.strip()
    names = _iana_names()
    if s == "UTC" or ("/" in s and s in names):
        return ZoneInfo(s)
    if _ABBREV.fullmatch(s) and s in names:
        raise Refused(TEMPLATES["refused_timezone_abbrev"].format(name=s))
    raise Refused(TEMPLATES["refused_timezone"].format(name=s))


def parse_when(raw: str, zone: Zone) -> Optional[datetime]:
    """An ISO 8601 time; an offset in the text wins over ``zone``.

    A wall time the clocks skip (02:30 on a spring-forward night) has no
    instant of its own and zoneinfo reads it on the old offset, so it goes
    through UTC to name the time it fires (03:30), as the confirmation must.
    """
    try:
        at = datetime.fromisoformat(raw.strip())
    except ValueError:
        return None
    return at if at.tzinfo else utc(at.replace(tzinfo=zone)).astimezone(zone)


# --------------------------------------------------------------------------
# Cron
# --------------------------------------------------------------------------


Stop = Literal["24", "100", "7day", "until"]


@dataclass(frozen=True)
class CronPlan:
    fires: tuple[datetime, ...]
    stop: Stop


def _raw_fires(expr: str, start: datetime, n: int) -> list[datetime]:
    it = croniter(expr, start)
    out: list[datetime] = []
    try:
        for _ in range(n):
            out.append(it.get_next(datetime))
    except Exception:  # a date that never comes, such as Feb 30
        pass
    return out


def plan_cron(
    expr: str,
    zone: Zone,
    now: datetime,
    until: Optional[datetime],
    *,
    until_raw: Optional[str] = None,
    checked: bool = False,
) -> CronPlan:
    """Every match on ``zone``'s clock from ``now``.

    The series stops at 24 fires (100 for one ``checked`` before it wakes
    anyone), 7 days or ``until``, whichever comes first.
    ``stop`` is "until" only when ``until`` falls before the 7-day end, since
    otherwise the horizon is what ended it.
    """
    if not croniter.is_valid(expr):
        raise Refused(BUILD_TOOL_RESULTS["cron_invalid"].format(expr=expr))
    try:
        _refuse_misread_cron(expr)
    except ValueError as e:
        raise Refused(TEMPLATES["refused_cron_misread"].format(problem=e)) from None
    local_now = now.astimezone(zone)
    raw = _raw_fires(expr, local_now, 30)
    fired = [utc(f) for f in raw]
    gap = min((b - a for a, b in zip(fired, fired[1:])), default=timedelta(days=1))
    if gap < MIN_CRON_GAP:
        raise Refused(
            TEMPLATES["refused_cron_gap"].format(
                expr=expr,
                gap=int(gap.total_seconds() // 60),
                least=int(MIN_CRON_GAP.total_seconds() // 60),
            )
        )

    end = utc(now) + HORIZON
    it = croniter(expr, local_now)
    fires: list[datetime] = []
    stop: Stop = "7day"
    most = MAX_LOOKS if checked else MAX_FIRES
    for _ in range(30000):
        try:
            at = it.get_next(datetime)
        except Exception:
            break
        if until is not None and at > until:
            stop = "until" if until < end else "7day"
            break
        if at > end:
            break
        fires.append(at)
        if len(fires) >= most:
            stop = "100" if checked else "24"
            break
    if not fires:
        if until is not None:
            raise Refused(
                BUILD_TOOL_RESULTS["cron_until_none"].format(
                    expr=expr, zone=zone_name(zone), raw=until_raw or until.isoformat()
                )
            )
        raise Refused(
            TEMPLATES["refused_cron_none"].format(expr=expr, zone=zone_name(zone))
        )
    return CronPlan(fires=tuple(fires), stop=stop)


# --------------------------------------------------------------------------
# One trigger entry
# --------------------------------------------------------------------------


class Checked(NamedTuple):
    """An entry that passed its checks: its kind, its label, and a timer's
    finished spec or what a pack kind's ``resolve`` still has to look up."""

    kind: str
    label: Optional[str]
    value: Any


def _error_lines(e: ValidationError, fields: Sequence[str]) -> list[str]:
    lines = []
    for err in e.errors():
        loc = ".".join(str(x) for x in err["loc"])
        typ = err["type"]
        top = str(err["loc"][0]) if err["loc"] else ""
        if typ == "extra_forbidden":
            if len(err["loc"]) == 1:
                if top in _NAME_LIKE:
                    lines.append(TEMPLATES["refused_unknown_field"].format(key=top))
                else:
                    lines.append(unknown_field_other(fields).format(key=top))
            else:
                lines.append(BUILD_TOOL_RESULTS["nested_unknown"].format(path=loc))
        elif typ == "missing":
            lines.append(BUILD_TOOL_RESULTS["required"].format(path=loc))
        else:
            msg = err["msg"]
            lines.append(
                BUILD_TOOL_RESULTS["generic"].format(
                    path=loc, message=msg[0].lower() + msg[1:]
                )
            )
    return lines


def check_trigger(raw: Any, now: datetime, user_tz: str) -> Any:
    """One entry as the model wrote it: a timer's finished spec, or what a
    pack kind's entry still has to look up (its handler's ask). Raises
    `Refused`."""
    return check_entry(raw, now, user_tz).value


def _labelled(raw: dict) -> dict:
    """The entry with its label settled: a ``title``, here or in its check,
    which models send for the same thing, is the label where there is none,
    and one too long is cut, since a name is no reason to refuse a wakeup.
    A label is one line with no angle brackets, since the wake block and the
    cancel notice quote it inside their own markup, and a blank one is none."""
    raw = dict(raw)
    names = [raw.get("label"), raw.pop("title", None)]
    if isinstance(raw.get("check"), dict):
        raw["check"] = dict(raw["check"])
        names.append(raw["check"].pop("title", None))
    for name in names:
        if name is not None and not isinstance(name, str):
            return {**raw, "label": name}
        if name and (line := quoted_line(name)):
            return {**raw, "label": line if len(line) <= LABEL_MAX else line[: LABEL_MAX - 1].rstrip() + "…"}
    return {**raw, "label": None}


def check_entry(raw: Any, now: datetime, user_tz: str) -> Checked:
    """`check_trigger` with the entry's kind and label beside it.

    Done by hand rather than by the pydantic model so every refusal is in the
    drafted wording and names its field.
    """
    if not isinstance(raw, dict):
        raise Refused(trigger_not_object(kinds()))
    raw = _labelled(raw)
    label = raw["label"]
    try:
        return _check(raw, now, user_tz)
    except Refused as e:
        if isinstance(label, str):
            e.label = label
        raise


def _check(raw: dict, now: datetime, user_tz: str) -> Checked:
    """The first group of problems (kind, until, timezone) is reported
    together; after that, the first failure of the entry's own kind is."""
    offered = kinds()
    model = trigger_model(offered)
    try:
        t = model.model_validate(raw)
    except ValidationError as e:
        raise Refused(*_error_lines(e, tuple(model.model_fields))) from None
    named = [k for k in offered if getattr(t, k) is not None]
    problems: list[str] = []
    if len(named) != 1:
        problems.append(refused_one_of(offered))
    if t.until is not None and t.cron is None:
        problems.append(BUILD_TOOL_RESULTS["until_needs_cron"])
    zone: Optional[ZoneInfo] = None
    try:
        zone = resolve_tz(t.timezone, user_tz)
    except Refused as e:
        problems.extend(e.lines)
    check = t.check.model_dump(exclude_none=True) if t.check is not None else None
    if check is not None:
        if t.at is None and t.cron is None:
            problems.append(BUILD_TOOL_RESULTS["check_needs_timer"])
        if "ask" in check and len({"script", "agent"} & check.keys()) or not {"ask", "script", "agent"} & check.keys():
            problems.append(BUILD_TOOL_RESULTS["check_one_of"])
        elif "agent" in check:
            check.setdefault("steps", STEPS_DEFAULT)
        elif {"data", "steps", "model"} & check.keys():
            problems.append(BUILD_TOOL_RESULTS["check_agents_own"])
    if problems:
        raise Refused(*problems)
    assert zone is not None
    kind = named[0]

    if kind == "at":
        text = t.at.strip()
        at = parse_when(text, zone)
        if at is None:
            raise Refused(BUILD_TOOL_RESULTS["at_unparseable"].format(s=text))
        if utc(at) - utc(now) < MIN_LEAD:
            user_now = clock(now, user_zone_of(user_tz), now)
            raise Refused(TEMPLATES["refused_soon"].format(s=text, now=user_now))
        if utc(at) - utc(now) > HORIZON:
            raise Refused(TEMPLATES["refused_horizon"].format(s=text))
        return Checked(
            kind,
            t.label,
            WakeupSpec(kind="at", label=t.label, timezone=zone_name(at.tzinfo), schedule=(at,), check=check),
        )

    if kind == "cron":
        expr = t.cron.strip()
        if len(expr) > MAX_CRON_CHARS:
            raise Refused(BUILD_TOOL_RESULTS["cron_too_long"])
        until = None
        until_raw = None
        if t.until is not None:
            until_raw = t.until.strip()
            until = parse_when(until_raw, zone)
            if until is None:
                raise Refused(BUILD_TOOL_RESULTS["until_unparseable"].format(s=until_raw))
            if until <= now:
                raise Refused(TEMPLATES["refused_until"].format(s=until_raw))
        plan = plan_cron(expr, zone, now, until, until_raw=until_raw, checked=check is not None)
        return Checked(
            kind,
            t.label,
            WakeupSpec(
                kind="cron",
                label=t.label,
                timezone=zone_name(zone),
                cron=expr,
                until_at=until,
                schedule=plan.fires,
                stop_reason=plan.stop,
                check=check,
            ),
        )

    kind_handler = handler(kind)
    if kind_handler is None or kind_handler.check is None:
        raise Refused(BUILD_TOOL_RESULTS["kind_unsettable"].format(kind=kind))
    ask = kind_handler.check(
        getattr(t, kind), label=t.label, zone=zone, own_zone=t.timezone is not None
    )
    return Checked(kind, t.label, ask)


def refusal_lines(
    label: Optional[str], problems: Sequence[str], *, many: bool
) -> list[str]:
    """A labelled entry's refusals start ``- {label}: `` when several entries were sent.

    With one entry the call itself says which it was; with several, the
    refusal has to name the one it is about.
    """
    if not (many and label):
        return list(problems)
    return [f"- {label}: {line[2:]}" for line in problems]
