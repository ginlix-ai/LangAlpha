"""The sums behind the usage page, one query per breakdown, all scoped to one user.

Cost is the estimate the server priced each call at (``token_usage.total_cost``,
USD, from the model manifest's rates), which is what the provider bills the
key that paid: the person's own (``is_byok``) or the server's.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from psycopg.rows import dict_row

from src.server.pack_api.db import get_db_connection

_COST = "coalesce((u.token_usage->>'total_cost')::numeric, 0)"
_SCOPE = "u.user_id = %(user)s and (%(since)s::timestamptz is null or u.created_at >= %(since)s)"


def _zone(name: str | None) -> str:
    try:
        return ZoneInfo(name).key if name else "UTC"
    except (ZoneInfoNotFoundError, ValueError):
        return "UTC"


async def summary(user_id: str, since: datetime | None) -> dict[str, Any]:
    args = {"user": user_id, "since": since}
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("select timezone from users where user_id = %s", (user_id,))
            row = await cur.fetchone()
            args["tz"] = _zone(row and row["timezone"])

            await cur.execute(
                f"""select count(*) as turns,
                           sum({_COST}) as cost,
                           sum({_COST}) filter (where u.is_byok) as own_key_cost,
                           min(u.created_at) as first_at
                      from conversation_usages u where {_SCOPE}""",
                args,
            )
            totals = await cur.fetchone()

            await cur.execute(
                f"""select m.key as model,
                           sum(coalesce((m.value->>'total_cost')::numeric, 0)) as cost,
                           sum(coalesce((m.value->>'call_count')::bigint, 0)) as calls,
                           sum(coalesce((m.value->>'input_tokens')::bigint, 0)) as input_tokens,
                           sum(coalesce((m.value->>'cached_tokens')::bigint, 0)) as cached_tokens,
                           sum(coalesce((m.value->>'output_tokens')::bigint, 0)) as output_tokens
                      from conversation_usages u
                      cross join lateral jsonb_each(
                        case when jsonb_typeof(u.token_usage->'by_model') = 'object'
                             then u.token_usage->'by_model' else '{{}}'::jsonb end) m
                     where {_SCOPE}
                     group by m.key order by cost desc, calls desc""",
                args,
            )
            models = await cur.fetchall()

            await cur.execute(
                f"""select (u.created_at at time zone %(tz)s)::date as day,
                           count(*) as turns, sum({_COST}) as cost
                      from conversation_usages u where {_SCOPE}
                     group by 1 order by 1""",
                args,
            )
            daily = await cur.fetchall()

            await cur.execute(
                f"""select u.workspace_id::text as workspace_id, w.name, w.status,
                           count(*) as turns, sum({_COST}) as cost
                      from conversation_usages u
                      left join workspaces w on w.workspace_id = u.workspace_id
                     where {_SCOPE}
                     group by 1, 2, 3 order by cost desc""",
                args,
            )
            workspaces = await cur.fetchall()

            await cur.execute(
                f"""select s.key as service, sum(coalesce((s.value->>'count')::bigint, 0)) as count
                      from conversation_usages u
                      cross join lateral jsonb_each(
                        case when jsonb_typeof(u.infrastructure_usage->'services') = 'object'
                             then u.infrastructure_usage->'services' else '{{}}'::jsonb end) s
                     where {_SCOPE}
                     group by 1 order by 2 desc""",
                args,
            )
            services = await cur.fetchall()

    return {
        "timezone": args["tz"],
        "totals": totals,
        "models": models,
        "daily": daily,
        "workspaces": workspaces,
        "services": services,
    }
