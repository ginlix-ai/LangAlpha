"""What a stored wakeup says about itself, in the model's vocabulary.

Every renderer reads a ``wakeups`` row mapping (the 2.1 column names), so the
set confirmation, the pending listing and the cancel notice are all worded
from the one row and cannot disagree about a time or a level. A pack kind's
part of each comes from its handler (``src.tools.wakeups.kinds``), which a
deployment without the pack still has for the rows left behind; a kind with
none at all reads as a plain line naming it.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal, Mapping, Optional

from src.server.database.wakeups.contract import SPENT, as_datetime, check_of
from src.tools.wakeups import kinds
from src.server.contracts.wakeup_clock import (
    by_day,
    clock,
    for_user,
    lead,
    same_clock,
    user_zone_of,
    when,
    zone_name,
    zone_of,
)
from src.tools.wakeups.wording import (
    CHECK_AGENT_WITH,
    CHECK_DESCS,
    CHECK_EARLIER,
    CHECK_EARLIER_LINE,
    CHECK_FOUND,
    CHECK_IS_DATA,
    CHECK_LAST,
    CHECK_SPENT,
    CHECK_STATE_WORDS,
)

CheckKind = Literal["ask", "script", "agent"]

_STOP_SET = {
    "24": "stopping at the 24-check limit",
    "100": "stopping at the 100-check limit",
    "until": "stopping at until",
    "7day": "stopping at the 7-day limit",
}
_STOP_PENDING = {
    "24": "the 24-check limit",
    "100": "the 100-check limit",
    "until": "the last before until",
    "7day": "the 7-day limit",
}


def quoted_line(text: str, cap: Optional[int] = None) -> str:
    """Text from elsewhere (a label the model wrote, a brokerage's failure
    message) made fit to quote inside a wakeup's own markup: one line, with
    no angle brackets to close the block early and no control or format
    characters, cut to ``cap`` when given."""
    kept = "".join(c for c in text if c not in "<>" and (c.isprintable() or c.isspace()))
    line = " ".join(kept.split())
    if cap is not None and len(line) > cap:
        line = line[: cap - 1].rstrip() + "…"
    return line


def _quoted_text(text: str) -> str:
    """A check's note made fit to quote: ``quoted_line`` on each of its lines."""
    return "\n".join(line for line in map(quoted_line, text.splitlines()) if line)


def check_kind(spec: Mapping[str, Any]) -> CheckKind:
    """What decides a check: a script beside an ``agent`` only feeds it."""
    return "agent" if spec.get("agent") else "script" if spec.get("script") else "ask"


def check_desc(row: Mapping[str, Any], user_tz: str) -> str:
    """The sentence a listed wakeup's check adds, with its last look."""
    spec = row.get("check_spec")
    if not spec:
        return ""
    fields = {k: quoted_line(str(spec.get(k) or ""), 200) for k in ("ask", "script", "agent")}
    kind = check_kind(spec)
    text = " " + CHECK_DESCS[kind].format(**fields).rstrip(".?!")
    if kind == "agent":
        sent = {**fields, "steps": spec.get("steps"), "data": quoted_line(", ".join(spec.get("data") or ())),
                "model": quoted_line(str(spec.get("model") or ""))}
        text += f" ({', '.join(words.format(**sent) for k, words in CHECK_AGENT_WITH.items() if sent[k])})"
    text += "."
    if log := row.get("check_log"):
        text += CHECK_LAST.format(**_look_fields(row, log[-1], user_tz, cap=200))
    return text


def _look_fields(row: Mapping[str, Any], entry: Mapping[str, Any], user_tz: str, *, cap: int) -> dict[str, str]:
    at = as_datetime(entry.get("at")) or datetime.now(timezone.utc)
    return {
        "at": when(at, zone_of(row.get("timezone"), user_tz)),
        "state": CHECK_STATE_WORDS[entry["state"]],
        "note": quoted_line(entry["note"], cap),
    }


#: How many quiet looks a wake's notice lists.
_EARLIER_SHOWN = 8


def check_lines(row: Mapping[str, Any], seq: int, user_tz: str) -> list[str]:
    """What the look before the slot ``seq``'s notice found, then the looks
    since the last that woke the thread; none for a wakeup with no check."""
    found = check_of(row, seq)
    if found is None:
        return []
    state = found["state"]
    if state == "failed" and row.get("status") == "armed":
        state = "failed_set"
    elif state == "wake" and row.get("status") == "armed" and check_kind(row["check_spec"]) == "ask":
        state = "wake_set"
    earlier: list[Mapping[str, Any]] = []
    for entry in reversed([e for e in row["check_log"] if e["seq"] < seq]):
        if entry["woke"] or len(earlier) == _EARLIER_SHOWN:
            break
        earlier.insert(0, entry)
    spec = row["check_spec"]
    asked = f"{quoted_line(spec['ask'])} " if spec.get("ask") and state != "failed_set" else ""
    lines = [CHECK_FOUND[state].format(note=asked + _quoted_text(found["note"]))]
    if earlier:
        lines.append(CHECK_EARLIER.format(lines="\n".join(
            CHECK_EARLIER_LINE.format(**_look_fields(row, e, user_tz, cap=300)) for e in earlier
        )))
    if row.get("stop_reason") == SPENT and seq == len(row.get("schedule") or ()):
        lines.append(CHECK_SPENT)
    return [*lines, CHECK_IS_DATA]


def schedule_of(row: Mapping[str, Any]) -> list[datetime]:
    return [a for a in (as_datetime(x) for x in row.get("schedule") or ()) if a is not None]


def _label_paren(row: Mapping[str, Any]) -> str:
    return f" ({row['label']})" if row.get("label") else ""


def _plural(n: int, noun: str) -> str:
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _handler(row: Mapping[str, Any]) -> Optional[kinds.WakeupKind]:
    return kinds.handler(str(row.get("kind") or ""))


def _unhandled(row: Mapping[str, Any]) -> str:
    # A kind no pack on disk words: its rows still list and cancel.
    return f"a {row.get('kind')} wakeup"


# --------------------------------------------------------------------------
# Listing and set lines
# --------------------------------------------------------------------------


def _body(
    row: Mapping[str, Any],
    now: datetime,
    user_tz: str,
    *,
    listing: bool,
    reading: Any,
) -> str:
    kind = row.get("kind")
    user_zone = user_zone_of(user_tz)
    zone = zone_of(row.get("timezone"), user_tz)
    if kind == "at":
        fire = schedule_of(row)[0]
        text = f"at {when(fire, zone)}"
        if not isinstance(zone, timezone):  # an offset the model wrote reads as itself
            same = same_clock(zone, user_zone)
            text += f" in {zone_name(zone)}" + (", the user's timezone" if same else "")
        text += f", {lead(fire, now)}"
        user = for_user(fire, zone, user_zone)
        return text + (f" ({user})" if user else "")
    if kind == "cron":
        return _cron_body(row, now, user_tz, listing=listing)
    handler = _handler(row)
    if handler is not None and handler.body is not None:
        return handler.body(row, now, user_tz, reading)
    return _unhandled(row)


def _cron_body(
    row: Mapping[str, Any], now: datetime, user_tz: str, *, listing: bool
) -> str:
    user_zone = user_zone_of(user_tz)
    zone = zone_of(row.get("timezone"), user_tz)
    same = same_clock(zone, user_zone)
    fires = schedule_of(row)
    done = int(row.get("fires_done") or 0)
    stop = row.get("stop_reason") or "7day"
    until = as_datetime(row.get("until_at"))
    where = f"in {zone_name(zone)}" + (", the user's timezone" if same else "")
    until_part = (
        (("," if same else "") + f" until {when(until, zone)}") if until else ""
    )
    head = f"cron {row.get('cron')} {where}{until_part}."
    first = fires[done] if listing and done < len(fires) else fires[0]
    last = fires[-1]

    def user(at: datetime) -> str:
        text = for_user(at, zone, user_zone)
        return f" ({text})" if text else ""

    shown = fires[done:] if listing else fires
    tail = by_day(shown, zone)
    by = f". {tail}" if tail else ""
    if listing:
        return (
            f"{head} {done} of {len(fires)} checks done; next {when(first, zone)}, {lead(first, now)}{user(first)}; "
            f"last {when(last, zone)}{user(last)}, {_STOP_PENDING[stop]}{by}"
        )
    return (
        f"{head} {_plural(len(fires), 'check')}, {_STOP_SET[stop]}: first {when(first, zone)}, "
        f"{lead(first, now)}{user(first)}; last {when(last, zone)}{user(last)}{by}"
    )


def _entry(row: Mapping[str, Any], body: str) -> str:
    return f"- {row.get('short_id')}{_label_paren(row)}: {body}."


def set_line(
    row: Mapping[str, Any], now: datetime, user_tz: str, *, reading: Any = None
) -> str:
    """One entry of a set confirmation: what was understood, to be checked before it fires.

    ``reading`` is what the kind read beside the row (a % trigger's latest
    price and the price it fires at), handed to the kind's ``body``.
    """
    return _entry(row, _body(row, now, user_tz, listing=False, reading=reading)) + check_desc(row, user_tz)


def pending_line(
    row: Mapping[str, Any], now: datetime, user_tz: str, *, reading: Any = None
) -> str:
    """One entry of the pending listing; a series shows its progress."""
    return _entry(row, _body(row, now, user_tz, listing=True, reading=reading)) + check_desc(row, user_tz)


# --------------------------------------------------------------------------
# Cancel
# --------------------------------------------------------------------------


def _what(row: Mapping[str, Any], user_tz: str, *, parens: bool) -> str:
    kind = row.get("kind")
    zone = zone_of(row.get("timezone"), user_tz)
    if kind == "at":
        return f"at {when(schedule_of(row)[0], zone)}"
    if kind == "cron":
        return f"cron {row.get('cron')} in {zone_name(zone)}"
    handler = _handler(row)
    if handler is not None and handler.what is not None:
        return handler.what(row, user_tz, parens)
    return _unhandled(row)


def short_desc(row: Mapping[str, Any]) -> str:
    """``NVDA pullback entry: cron */5 10-15 * * 1-5 in America/New_York``, for a cancelled list."""
    user_tz = row.get("timezone") or "UTC"
    what = _what(row, user_tz, parens=True)
    return f"{row['label']}: {what}" if row.get("label") else what


def cancel_label(
    row: Mapping[str, Any], user_tz: str, now: Optional[datetime] = None
) -> str:
    """The ``{label}`` of a user-cancelled row: what it was, when it was set, how far it got."""
    created = as_datetime(row.get("created_at"))
    kind = row.get("kind")
    handler = _handler(row)
    zone = None
    if handler is not None and handler.zone is not None:
        zone = handler.zone(row, created or datetime.now(timezone.utc))
    if zone is None:
        zone = zone_of(row.get("timezone"), user_tz)
    # The row's own parentheses already frame a series, so it reads bare
    # where the tool's cancel result names it "cron ...".
    what = (
        f"{row.get('cron')} in {zone_name(zone)}"
        if kind == "cron"
        else _what(row, user_tz, parens=False)
    )
    ref = now or created
    set_at = clock(created, zone, ref) if created and ref else None
    set_part = f"set at {set_at}" if set_at else None

    progress = None
    if kind == "cron":
        progress = (
            f"{int(row.get('fires_done') or 0)} of {len(schedule_of(row))} checks done"
        )
    fired = None
    fired_at = as_datetime(row.get("last_fired_at"))
    undelivered = int(row.get("last_fired_seq") or 0) > int(
        row.get("delivered_seq") or 0
    )
    if fired_at and (undelivered or row.get("status") == "fired"):
        fired = f"which had fired at {clock(fired_at, zone, fired_at)}"
        if handler is not None and handler.fired_detail is not None:
            fired += handler.fired_detail(row)
        fired += " before it reached you"

    if row.get("label"):
        inner = ", ".join(x for x in (what, set_part, progress, fired) if x)
        return f"{row['label']} ({inner})"
    text = ", ".join(x for x in (what, set_part) if x)
    if progress:
        text += f" ({progress})"
    if fired:
        text += f", {fired}"
    return text
