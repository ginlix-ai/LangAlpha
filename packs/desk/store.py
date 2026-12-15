"""The Desk's rows: one per tracked plan."""

from __future__ import annotations

from typing import Any

from psycopg.rows import dict_row

from src.packs.desk.plans import PlanIn
from src.server.pack_api.db import encoded_jsonb, get_db_connection, strip_pg_nul_str

_COLUMNS = (
    "plan_id, user_id, workspace_id, thread_id, instrument, quote_symbol, venue, reference_price, headline, bias, "
    "valid_until, setups, rules, events, file_path, status, created_at, updated_at"
)


async def record_plan(
    user_id: str, plan: PlanIn, *, workspace_id: str | None, thread_id: str | None
) -> tuple[dict[str, Any], int]:
    """Insert ``plan`` and supersede the user's open plan on the same
    instrument, in one transaction. Returns the new row and how many it replaced."""
    async with (
        get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=dict_row) as cur,
    ):
        await cur.execute(
            """
            UPDATE desk_plans SET status = 'superseded'
            WHERE user_id = %s AND instrument = %s AND status = 'open'
            """,
            (user_id, plan.instrument),
        )
        replaced = cur.rowcount
        await cur.execute(
            f"""
            INSERT INTO desk_plans
                (user_id, workspace_id, thread_id, instrument, quote_symbol, venue, reference_price,
                 headline, bias, valid_until, setups, rules, events, file_path)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING {_COLUMNS}
            """,
            (
                user_id,
                workspace_id or None,
                thread_id,
                plan.instrument,
                plan.quote_symbol,
                plan.venue,
                plan.reference_price,
                strip_pg_nul_str(plan.headline),
                strip_pg_nul_str(plan.bias),
                plan.valid_until,
                encoded_jsonb(plan.setups_for_storage()),
                encoded_jsonb(plan.rules),
                encoded_jsonb([e.model_dump() for e in plan.events]),
                plan.file_path,
            ),
        )
        return await cur.fetchone(), replaced


async def list_plans(
    user_id: str, *, status: str = "open", limit: int = 50
) -> list[dict[str, Any]]:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT {_COLUMNS} FROM desk_plans
            WHERE user_id = %s AND status = %s
            ORDER BY created_at DESC LIMIT %s
            """,
            (user_id, status, limit),
        )
        return await cur.fetchall()


async def set_status(user_id: str, plan_id: str, status: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"UPDATE desk_plans SET status = %s WHERE user_id = %s AND plan_id = %s RETURNING {_COLUMNS}",
            (status, user_id, plan_id),
        )
        return await cur.fetchone()


async def delete_plan(user_id: str, plan_id: str) -> bool:
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "DELETE FROM desk_plans WHERE user_id = %s AND plan_id = %s",
            (user_id, plan_id),
        )
        return cur.rowcount > 0
