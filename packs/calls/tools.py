"""The agent's view of the user's calls: what is on the calendar, and the
notes of a call that is over. Booking stays in the app, where the user sees
the link checked before a bot is sent into someone's meeting."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any

from langchain_core.tools import tool

from src.packs.calls import earnings, store

CALENDAR = "CallCalendar"
NOTES = "MeetingNotes"

_MAX_NOTES_CHARS = 30_000


def _when(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%a %Y-%m-%d %H:%M UTC")


def make_call_calendar(user_id: str | None) -> Any:
    @tool(CALENDAR)
    async def call_calendar(days_ahead: int = 14, days_back: int = 0) -> str:
        """List the user's booked calls and the earnings calls of the tickers they track.

        Use it when the user asks what calls or earnings are coming up, or which
        recent calls have notes. Booked calls carry an id for MeetingNotes.

        Args:
            days_ahead: Days after today to cover, 0 to 60.
            days_back: Days before today to cover, 0 to 60.
        """
        if user_id is None:
            return "No calendar: this conversation has no user."
        days_ahead, days_back = max(0, min(days_ahead, 60)), max(0, min(days_back, 60))
        today = datetime.now(UTC).date()
        start, end = today - timedelta(days=days_back), today + timedelta(days=days_ahead)
        prefs = await store.get_preferences(user_id)
        rows = await store.list_meetings(
            user_id,
            datetime.combine(start, datetime.min.time(), UTC),
            datetime.combine(end + timedelta(days=1), datetime.min.time(), UTC),
        )
        lines = [f"Calls from {start} to {end}:"]
        for r in rows:
            notes = " · notes ready" if r["has_summary"] else ""
            lines.append(f"- {_when(r['starts_at'])} · {r['title']} ({r['platform']}, {r['status']}{notes}) · id {r['meeting_id']}")
        if not rows:
            lines.append("- No booked calls.")
        tickers: list[str] = list(prefs["tickers"])
        if tickers:
            try:
                events = await earnings.upcoming(tickers, start, end)
                lines.append(f"Earnings dates for tracked tickers ({', '.join(tickers)}):")
                lines.extend(_event_line(e) for e in events)
                if not events:
                    lines.append("- None in this range.")
            except earnings.SourceMissing:
                lines.append("Earnings dates: no earnings source on this server.")
        else:
            lines.append("The user tracks no tickers on the call calendar (Calls → Call Calendar → Preferences).")
        return "\n".join(lines)

    return call_calendar


def _event_line(e: earnings.EarningsEvent) -> str:
    est = f" · EPS est {e.eps_estimated:g}" if e.eps_estimated is not None else ""
    act = f" · EPS {e.eps_actual:g}" if e.eps_actual is not None else ""
    return f"- {date.fromisoformat(e.date):%a %Y-%m-%d} · {e.symbol}{est}{act}"


def make_meeting_notes(user_id: str | None) -> Any:
    @tool(NOTES)
    async def meeting_notes(meeting_id: str, include_transcript: bool = False) -> str:
        """Read the summary of a call the user booked, and its transcript if asked.

        Use it for questions about a booked call that is over; take the id from
        CallCalendar. Ask for the transcript only when the summary cannot answer.

        Args:
            meeting_id: The call's id, as CallCalendar lists it.
            include_transcript: Also return the transcript, cut at 30,000 characters.
        """
        if user_id is None:
            return "No notes: this conversation has no user."
        try:
            uuid.UUID(meeting_id)
        except ValueError:
            row = None
        else:
            row = await store.get_meeting(user_id, meeting_id, with_text=True)
        if row is None:
            return f"No booked call has the id {meeting_id!r}; list them with CallCalendar."
        head = f"{row['title']} · {_when(row['starts_at'])} · {row['status']}"
        if not row["summary"] and not row["transcript"]:
            return f"{head}\nNo notes yet: the call has no transcript. The user adds one in Calls → Meeting Agent."
        parts = [head, row["summary"] or "No summary yet."]
        if include_transcript and row["transcript"]:
            text = row["transcript"]
            cut = " (cut)" if len(text) > _MAX_NOTES_CHARS else ""
            parts.append(f"Transcript{cut}:\n{text[:_MAX_NOTES_CHARS]}")
        return "\n\n".join(parts)

    return meeting_notes
