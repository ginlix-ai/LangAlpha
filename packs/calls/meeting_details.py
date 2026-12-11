"""Reading pasted meeting details into a call the agent can join.

"Check & Extract" runs here: the link is found and classified by rule, since
which links a bot can join is a fact about the platforms and not a judgement,
and the rest (title, time, attendees) is read by the user's model when the
server has one, with a rule-based reading as the fallback. The result is a
draft the user confirms before anything is booked.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field

Platform = Literal["zoom", "google_meet", "teams", "webex"]

#: A call starting sooner than this is booked without pre-verifying its link.
VERIFY_WINDOW = timedelta(minutes=30)

#: Abbreviations people write in invites, read as the zone in force on the day.
_ZONE_ABBREVIATIONS = {
    "ET": "America/New_York", "EST": "America/New_York", "EDT": "America/New_York",
    "CT": "America/Chicago", "CST": "America/Chicago", "CDT": "America/Chicago",
    "MT": "America/Denver", "MST": "America/Denver", "MDT": "America/Denver",
    "PT": "America/Los_Angeles", "PST": "America/Los_Angeles", "PDT": "America/Los_Angeles",
    "GMT": "Europe/London", "BST": "Europe/London", "UK": "Europe/London",
    "CET": "Europe/Paris", "CEST": "Europe/Paris",
    "HKT": "Asia/Hong_Kong", "SGT": "Asia/Singapore", "JST": "Asia/Tokyo",
    "KST": "Asia/Seoul", "IST": "Asia/Kolkata", "AEST": "Australia/Sydney",
    "AEDT": "Australia/Sydney", "ICT": "Asia/Ho_Chi_Minh", "UTC": "UTC",
}

#: Links a bot can join, by platform.
_JOINABLE: tuple[tuple[Platform, re.Pattern[str]], ...] = (
    ("zoom", re.compile(r"https?://(?:[\w-]+\.)?zoom\.(?:us|com)/(?:j|my|w|s)/[\w.?=&%-]+", re.I)),
    ("zoom", re.compile(r"https?://(?:[\w-]+\.)?zoomgov\.com/j/[\w.?=&%-]+", re.I)),
    ("google_meet", re.compile(r"https?://meet\.google\.com/[a-z]{3}-[a-z]{4}-[a-z]{3}\b", re.I)),
    ("teams", re.compile(r"https?://teams\.(?:microsoft|live)\.com/(?:l/meetup-join|meet)/[^\s<>\"]+", re.I)),
    ("webex", re.compile(r"https?://[\w-]+\.webex\.com/(?:meet|join|[\w-]+/j\.php|wbxmjs)[^\s<>\"]*", re.I)),
)

#: Links that look like a call but open a page a bot cannot get past, with the
#: reason shown to the user. Read in the app as "unsupported URL patterns".
UNSUPPORTED_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("zoom_registration", re.compile(r"zoom\.(?:us|com)/(?:meeting|webinar)/register", re.I),
     "a Zoom registration page: register first, then paste the join link you are sent"),
    ("zoom_events", re.compile(r"events\.zoom\.us", re.I),
     "a Zoom Events lobby, which needs a signed-in attendee"),
    ("teams_live", re.compile(r"teams\.microsoft\.com/l/(?:event|broadcast)", re.I),
     "a Teams live event, which a bot cannot join"),
    ("calendar_link", re.compile(r"(?:calendar\.google\.com|outlook\.(?:office|live)\.com/calendar)", re.I),
     "a calendar entry: open it and paste the meeting link inside"),
    ("short_link", re.compile(r"https?://(?:bit\.ly|tinyurl\.com|t\.co|ow\.ly|lnkd\.in)/", re.I),
     "a shortened link: paste the full meeting address"),
    ("webcast", re.compile(r"(?:webcast|edge\.media-server\.com|onlinexperiences\.com|choruscall)", re.I),
     "a webcast player: earnings webcasts are on the calendar already"),
)

_URL = re.compile(r"https?://[^\s<>\"')]+", re.I)
#: A labelled line, so a ``pwd=`` inside the join link is never read as one.
_PASSCODE = re.compile(r"^\s*(?:meeting\s+)?(?:passcode|password|pin|access code)\s*[:=\-]\s*([A-Za-z0-9 ]{3,30}?)\s*$", re.I | re.M)
_TITLE = re.compile(r"^\s*(?:title|subject|topic|meeting)\s*[:\-]\s*(.+)$", re.I | re.M)
_WHEN = re.compile(r"^\s*(?:date(?: and| &)? time|when|time|date|starts?)\s*[:\-]\s*(.+)$", re.I | re.M)
_WHO = re.compile(r"^\s*(?:attendee(?: name)?s?|participants?|guests?|with|speakers?)\s*[:\-]\s*(.+)$", re.I | re.M)
_ZONE_TAIL = re.compile(r"\b([A-Z]{2,4})\s*$")


class DetailsRefused(ValueError):
    """The details hold no link a bot can join; the words say why."""

    def __init__(self, message: str, code: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Attendee:
    name: str
    role: str | None = None


@dataclass
class MeetingDraft:
    title: str
    meeting_url: str
    platform: Platform
    passcode: str | None
    starts_at: datetime | None
    timezone: str | None
    attendees: list[Attendee] = field(default_factory=list)
    #: Sentences the form shows above the Book button.
    warnings: list[str] = field(default_factory=list)


class _Extracted(BaseModel):
    """What the model reads off pasted details; the link is never taken from it."""

    title: str | None = Field(None, description="The meeting's title or subject, as written")
    starts_at_local: str | None = Field(
        None, description="Start date and time as ISO 8601 without offset, e.g. 2025-01-21T20:00"
    )
    timezone: str | None = Field(
        None, description="IANA zone the time is written in, e.g. America/New_York; null if none is given"
    )
    passcode: str | None = Field(None, description="Meeting passcode or password, if any")
    attendees: list[str] = Field(
        default_factory=list,
        description="Each attendee as 'Name' or 'Name (role)', e.g. 'Jane Doe (Expert Interviewee)'",
    )


_EXTRACT_SYSTEM = (
    "You read meeting invitations pasted by an investment analyst. Return only what the text "
    "states; leave a field null when it is not there. Never invent a time or a passcode."
)


def classify_link(text: str) -> tuple[str, Platform]:
    """The first joinable link in ``text`` and its platform. Raises
    ``DetailsRefused`` naming why when the only links are ones a bot cannot
    join, or when there is no link at all."""
    found: list[tuple[int, str, Platform]] = []
    for platform, pattern in _JOINABLE:
        for match in pattern.finditer(text):
            found.append((match.start(), match.group(0).rstrip(".,;"), platform))
    if found:
        _, url, platform = min(found)
        return url, platform
    for url_match in _URL.finditer(text):
        for code, pattern, why in UNSUPPORTED_PATTERNS:
            if pattern.search(url_match.group(0)):
                raise DetailsRefused(f"The link is {why}.", code)
    if _URL.search(text):
        raise DetailsRefused(
            "The link is not a Zoom, Google Meet, Microsoft Teams or Webex meeting link.",
            "unknown_platform",
        )
    raise DetailsRefused("Paste the meeting's join link with the details.", "no_link")


def _zone(name: str | None) -> ZoneInfo | None:
    if not name:
        return None
    name = _ZONE_ABBREVIATIONS.get(name.strip().upper(), name.strip())
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError):
        return None


def _attendee(text: str) -> Attendee | None:
    text = text.strip(" ,;")
    if not text:
        return None
    match = re.fullmatch(r"(.+?)\s*\((.+)\)", text)
    if match:
        return Attendee(match.group(1).strip(), match.group(2).strip())
    return Attendee(text)


def _split_attendees(line: str) -> list[Attendee]:
    # Commas inside a role's brackets do not split it.
    parts, depth, current = [], 0, ""
    for ch in line:
        depth += ch == "("
        depth -= ch == ")"
        if ch in ",;" and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += ch
    parts.append(current)
    return [a for p in parts if (a := _attendee(p))]


def _rule_reading(text: str, user_zone: str | None) -> _Extracted:
    title = m.group(1).strip() if (m := _TITLE.search(text)) else None
    passcode = m.group(1).strip() if (m := _PASSCODE.search(text + "\n")) else None
    attendees = [a.name + (f" ({a.role})" if a.role else "") for a in _split_attendees(m.group(1))] if (m := _WHO.search(text)) else []
    starts, zone = None, None
    if m := _WHEN.search(text):
        when = m.group(1).strip()
        if z := _ZONE_TAIL.search(when):
            if _zone(z.group(1)):
                zone = _ZONE_ABBREVIATIONS.get(z.group(1).upper(), z.group(1))
                when = when[: z.start()].strip(" ,")
        try:
            from dateutil import parser as date_parser

            starts = date_parser.parse(when, fuzzy=True).replace(tzinfo=None).isoformat(timespec="minutes")
        except (ValueError, OverflowError, ImportError):
            starts = None
    return _Extracted(title=title, starts_at_local=starts, timezone=zone or user_zone,
                      passcode=passcode, attendees=attendees)


async def _model_reading(text: str, user_id: str) -> _Extracted | None:
    from src.server.pack_api.runtime import llm_service

    service = llm_service()
    if service is None:
        return None
    try:
        return await service.complete(
            user_id=user_id,
            system_prompt=_EXTRACT_SYSTEM,
            user_prompt=f"<invitation>\n{text[:6000]}\n</invitation>",
            response_schema=_Extracted,
            slot="background",
        )
    except Exception:  # noqa: BLE001 - the rule reading stands in for any model failure
        return None


async def extract(text: str, *, user_id: str, user_zone: str | None, now: datetime | None = None,
                  use_model: bool = True) -> MeetingDraft:
    """Read pasted details into a draft. Raises ``DetailsRefused``."""
    url, platform = classify_link(text)
    rules = _rule_reading(text, user_zone)
    model = await _model_reading(text, user_id) if use_model else None
    reading = rules if model is None else _Extracted(
        title=model.title or rules.title,
        starts_at_local=model.starts_at_local or rules.starts_at_local,
        timezone=model.timezone or rules.timezone,
        passcode=model.passcode or rules.passcode,
        attendees=model.attendees or rules.attendees,
    )
    zone = _zone(reading.timezone) or _zone(user_zone) or UTC
    starts_at = None
    if reading.starts_at_local:
        try:
            starts_at = datetime.fromisoformat(reading.starts_at_local)
            if starts_at.tzinfo is None:
                starts_at = starts_at.replace(tzinfo=zone)
        except ValueError:
            starts_at = None
    draft = MeetingDraft(
        title=(reading.title or _default_title(platform))[:200],
        meeting_url=url,
        platform=platform,
        passcode=reading.passcode,
        starts_at=starts_at,
        timezone=getattr(zone, "key", "UTC"),
        attendees=[a for raw in reading.attendees if (a := _attendee(raw))],
    )
    draft.warnings = timing_warnings(starts_at, now or datetime.now(UTC))
    return draft


def timing_warnings(starts_at: datetime | None, now: datetime) -> list[str]:
    if starts_at is None:
        return ["No start time was found: set one before booking."]
    if starts_at < now - timedelta(minutes=5):
        return ["This call's start time has passed."]
    if starts_at - now < VERIFY_WINDOW:
        return ["This call starts within 30 minutes, so it is booked without verifying the link first."]
    return []


def _default_title(platform: Platform) -> str:
    return {
        "zoom": "Zoom meeting",
        "google_meet": "Google Meet call",
        "teams": "Teams meeting",
        "webex": "Webex meeting",
    }[platform]


def as_utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
