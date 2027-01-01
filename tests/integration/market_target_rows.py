"""Armed price targets for tests of what still drains them: alerts are set as
wakeups now, so no product code writes a target."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone


async def seed_target(
    thread,
    symbol: str,
    *,
    market: str = "stock",
    value: float = 10.0,
    warn_in: timedelta | None = None,
    expires_in: timedelta = timedelta(hours=6),
) -> str:
    """An armed ``above`` target on *thread*; its id. It warns half an hour before it lapses unless *warn_in* says when."""
    from src.packs.finance.database import market_targets

    if warn_in is None:
        warn_in = expires_in - timedelta(minutes=30)
    now = datetime.now(timezone.utc)
    async with market_targets.get_db_connection() as conn:
        cur = await conn.execute(
            """
            INSERT INTO market_watch_targets (
                conversation_thread_id, user_id, symbol, market, kind, value,
                expires_at, warn_at
            )
            VALUES (%s, %s, %s, %s, 'above', %s, %s, %s)
            RETURNING target_id::text AS target_id
            """,
            (
                thread.id,
                thread.user_id,
                symbol,
                market,
                value,
                now + expires_in,
                now + warn_in,
            ),
        )
        row = await cur.fetchone()
    return row["target_id"] if isinstance(row, dict) else row[0]
