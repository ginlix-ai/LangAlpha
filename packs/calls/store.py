"""The pack's rows: booked meetings, cached summaries and preferences."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from src.server.pack_api.db import encoded_jsonb, get_db_connection, strip_pg_nul_str

_MEETING_COLUMNS = (
    "meeting_id, user_id, title, meeting_url, platform, passcode, starts_at, attendees, language, "
    "custom_guide, status, bot_id, error, created_at, updated_at, "
    "(transcript IS NOT NULL) AS has_transcript, (summary IS NOT NULL) AS has_summary"
)

PREFERENCE_DEFAULTS: dict[str, Any] = {
    "tickers": [],
    "default_language": "auto",
    "custom_guide": None,
    "show_earnings": True,
    "show_meetings": True,
    "week_starts_on": 0,
}


async def create_meeting(user_id: str, fields: dict[str, Any]) -> dict[str, Any]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            INSERT INTO calls_meetings
                (user_id, title, meeting_url, platform, passcode, starts_at, attendees,
                 language, custom_guide, bot_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING {_MEETING_COLUMNS}
            """,
            (
                user_id, fields["title"], fields["meeting_url"], fields["platform"], fields.get("passcode"),
                fields["starts_at"], encoded_jsonb(fields.get("attendees") or []), fields.get("language") or "auto",
                strip_pg_nul_str(fields.get("custom_guide")), fields.get("bot_id"),
            ),
        )
        return await cur.fetchone()


async def list_meetings(user_id: str, start: datetime | None = None, end: datetime | None = None,
                        *, include_cancelled: bool = False) -> list[dict[str, Any]]:
    where, params = ["user_id = %s"], [user_id]
    if start is not None:
        where.append("starts_at >= %s")
        params.append(start)
    if end is not None:
        where.append("starts_at < %s")
        params.append(end)
    if not include_cancelled:
        where.append("status <> 'cancelled'")
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_MEETING_COLUMNS} FROM calls_meetings WHERE {' AND '.join(where)} "
            "ORDER BY starts_at LIMIT 500",
            params,
        )
        return await cur.fetchall()


async def get_meeting(user_id: str, meeting_id: str, *, with_text: bool = False) -> dict[str, Any] | None:
    columns = _MEETING_COLUMNS + (", transcript, summary" if with_text else "")
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {columns} FROM calls_meetings WHERE user_id = %s AND meeting_id = %s",
            (user_id, meeting_id),
        )
        return await cur.fetchone()


async def update_meeting(user_id: str, meeting_id: str, **fields: Any) -> dict[str, Any] | None:
    allowed = {"status", "transcript", "summary", "error", "bot_id", "title", "starts_at", "language", "custom_guide"}
    sets, params = [], []
    for name, value in fields.items():
        if name not in allowed:
            raise ValueError(f"{name} is not a meeting field")
        sets.append(f"{name} = %s")
        params.append(strip_pg_nul_str(value) if isinstance(value, str) else value)
    if not sets:
        return await get_meeting(user_id, meeting_id)
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"UPDATE calls_meetings SET {', '.join(sets)} WHERE user_id = %s AND meeting_id = %s "
            f"RETURNING {_MEETING_COLUMNS}",
            (*params, user_id, meeting_id),
        )
        return await cur.fetchone()


async def delete_meeting(user_id: str, meeting_id: str) -> bool:
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "DELETE FROM calls_meetings WHERE user_id = %s AND meeting_id = %s", (user_id, meeting_id)
        )
        return cur.rowcount > 0


async def get_preferences(user_id: str) -> dict[str, Any]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT tickers, default_language, custom_guide, show_earnings, show_meetings, week_starts_on "
            "FROM calls_preferences WHERE user_id = %s",
            (user_id,),
        )
        row = await cur.fetchone()
    return {**PREFERENCE_DEFAULTS, **(row or {})}


async def put_preferences(user_id: str, prefs: dict[str, Any]) -> dict[str, Any]:
    merged = {**PREFERENCE_DEFAULTS, **prefs}
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            INSERT INTO calls_preferences
                (user_id, tickers, default_language, custom_guide, show_earnings, show_meetings, week_starts_on)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_id) DO UPDATE SET
                tickers = EXCLUDED.tickers,
                default_language = EXCLUDED.default_language,
                custom_guide = EXCLUDED.custom_guide,
                show_earnings = EXCLUDED.show_earnings,
                show_meetings = EXCLUDED.show_meetings,
                week_starts_on = EXCLUDED.week_starts_on
            RETURNING tickers, default_language, custom_guide, show_earnings, show_meetings, week_starts_on
            """,
            (
                user_id, encoded_jsonb(merged["tickers"]), merged["default_language"],
                strip_pg_nul_str(merged["custom_guide"]), merged["show_earnings"], merged["show_meetings"],
                merged["week_starts_on"],
            ),
        )
        return await cur.fetchone()


async def cached_summary(user_id: str, symbol: str, year: int, quarter: int, language: str,
                         guide_digest: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT summary_id, symbol, company, year, quarter, call_date, language, summary, created_at "
            "FROM calls_summaries WHERE user_id = %s AND symbol = %s AND year = %s AND quarter = %s "
            "AND language = %s AND guide_digest = %s",
            (user_id, symbol, year, quarter, language, guide_digest),
        )
        return await cur.fetchone()


async def save_summary(user_id: str, *, symbol: str, company: str | None, year: int, quarter: int,
                       call_date: str | None, language: str, guide_digest: str, summary: str) -> dict[str, Any]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            INSERT INTO calls_summaries
                (user_id, symbol, company, year, quarter, call_date, language, guide_digest, summary)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_id, symbol, year, quarter, language, guide_digest)
                DO UPDATE SET summary = EXCLUDED.summary, created_at = now()
            RETURNING summary_id, symbol, company, year, quarter, call_date, language, summary, created_at
            """,
            (user_id, symbol, company, year, quarter, call_date, language, guide_digest,
             strip_pg_nul_str(summary)),
        )
        return await cur.fetchone()


async def recent_summaries(user_id: str, limit: int = 20) -> list[dict[str, Any]]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT summary_id, symbol, company, year, quarter, call_date, language, created_at "
            "FROM calls_summaries WHERE user_id = %s ORDER BY created_at DESC LIMIT %s",
            (user_id, limit),
        )
        return await cur.fetchall()


async def get_summary(user_id: str, summary_id: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT summary_id, symbol, company, year, quarter, call_date, language, summary, created_at "
            "FROM calls_summaries WHERE user_id = %s AND summary_id = %s",
            (user_id, summary_id),
        )
        return await cur.fetchone()
