"""Which pasted links the meeting agent books, and what it reads off an invite."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.pack("calls")


def _classify(text: str):
    from src.packs.calls.meeting_details import classify_link

    return classify_link(text)


@pytest.mark.parametrize(
    ("text", "platform"),
    [
        ("Join https://us02web.zoom.us/j/1234567890?pwd=x", "zoom"),
        ("https://meet.google.com/abc-defg-hij", "google_meet"),
        ("https://teams.microsoft.com/l/meetup-join/19%3ameeting_x/0?context=y", "teams"),
        ("https://acme.webex.com/meet/jane.doe", "webex"),
    ],
)
def test_a_joinable_link_is_found_with_its_platform(text, platform):
    assert _classify(text)[1] == platform


@pytest.mark.parametrize(
    ("text", "code"),
    [
        ("https://zoom.us/webinar/register/WN_abc", "zoom_registration"),
        ("https://events.zoom.us/ev/abc", "zoom_events"),
        ("https://teams.microsoft.com/l/event/abc", "teams_live"),
        ("https://calendar.google.com/calendar/event?eid=x", "calendar_link"),
        ("https://bit.ly/3abc", "short_link"),
        ("https://edge.media-server.com/mmc/p/abc", "webcast"),
        ("https://example.com/call", "unknown_platform"),
        ("Tomorrow at 8pm, dial in", "no_link"),
    ],
)
def test_a_link_no_bot_can_join_is_refused_with_why(text, code):
    from src.packs.calls.meeting_details import DetailsRefused

    with pytest.raises(DetailsRefused) as refused:
        _classify(text)
    assert refused.value.code == code


def test_an_invite_is_read_by_rule_when_no_model_is_asked():
    from src.packs.calls.meeting_details import extract

    invite = (
        "Title: Example Meeting\n"
        "Join Zoom Meeting: https://web.zoom.us/j/1234567?pwd=abc\n"
        "Meeting Passcode: 123 456\n"
        "Date and Time: Jan 21, 2027, 8pm ET\n"
        "Attendee Names: John Doe (Host), Jane Doe (Expert, Interviewee)\n"
    )
    now = datetime(2027, 1, 1, tzinfo=UTC)
    draft = asyncio.run(extract(invite, user_id="u", user_zone="UTC", now=now, use_model=False))
    assert draft.title == "Example Meeting"
    assert draft.passcode == "123 456"  # not the pwd= in the link
    assert draft.starts_at is not None and draft.starts_at.isoformat() == "2027-01-21T20:00:00-05:00"
    assert [(a.name, a.role) for a in draft.attendees] == [
        ("John Doe", "Host"),
        ("Jane Doe", "Expert, Interviewee"),
    ]
    assert draft.warnings == []


def test_a_call_starting_soon_is_booked_with_a_warning():
    from src.packs.calls.meeting_details import timing_warnings

    now = datetime(2027, 1, 1, 12, tzinfo=UTC)
    assert timing_warnings(now + timedelta(minutes=10), now)
    assert timing_warnings(now - timedelta(hours=1), now)
    assert timing_warnings(None, now)
    assert timing_warnings(now + timedelta(hours=2), now) == []
