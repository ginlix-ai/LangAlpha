"""conversation_usages: the write-once per-run usage record."""

import logging
from collections.abc import Sequence
from typing import Any, Dict, Optional, TypedDict

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.server.contracts.msg_types import AGENT_MSG_TYPE
from src.server.database import pool
from src.server.database.shared_workspaces import refuse_holder
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)


async def create_usage_record(
    usage_data: Dict[str, Any], conn: Optional[AsyncConnection] = None
) -> bool:
    """
    Create a usage record in conversation_usages table.

    Args:
        usage_data: Usage data dict with structure:
            {
                "conversation_usage_id": str,
                "conversation_response_id": str,
                "user_id": str,
                "conversation_thread_id": str,
                "workspace_id": str,
                "msg_type": str,
                "status": str,
                "token_usage": dict (JSONB),
                "infrastructure_usage": dict (JSONB, optional),
                "token_credits": float,
                "infrastructure_credits": float,
                "total_credits": float,
                "credit_exempt": bool (optional; the work is not charged),
                "created_at": datetime
            }
        conn: Optional connection (for transactions)

    Returns:
        True if successful

    Raises:
        psycopg.Error: On database errors
        HolderNotAPerson: When ``user_id`` names a shared workspace's holder

    ``user_id`` is the account the run is recorded as
    (``TurnIdentity.recorded_as``). Who sent it is the ``user_id`` of the
    ``conversation_responses`` row ``conversation_response_id`` names, for a
    turn's row and a subagent's. A model call between turns (a compact, a
    hand-off brief, a title) is written under an id of its own that names no run row.
    """
    refuse_holder(usage_data["user_id"], "usage record")

    async def _create(cur):
        await cur.execute(
            """
            INSERT INTO conversation_usages (
                conversation_usage_id,
                conversation_response_id,
                user_id,
                conversation_thread_id,
                workspace_id,
                msg_type,
                status,
                token_usage,
                infrastructure_usage,
                token_credits,
                infrastructure_credits,
                total_credits,
                is_byok,
                credit_exempt,
                created_at
            ) VALUES (
                %(conversation_usage_id)s,
                %(conversation_response_id)s,
                %(user_id)s,
                %(conversation_thread_id)s,
                %(workspace_id)s,
                %(msg_type)s,
                %(status)s,
                %(token_usage)s,
                %(infrastructure_usage)s,
                %(token_credits)s,
                %(infrastructure_credits)s,
                %(total_credits)s,
                %(is_byok)s,
                %(credit_exempt)s,
                %(created_at)s
            )
        """,
            {
                "conversation_usage_id": usage_data["conversation_usage_id"],
                "conversation_response_id": usage_data["conversation_response_id"],
                "user_id": usage_data["user_id"],
                "conversation_thread_id": usage_data["conversation_thread_id"],
                "workspace_id": usage_data["workspace_id"],
                "msg_type": usage_data.get("msg_type", AGENT_MSG_TYPE),
                "status": usage_data.get("status", "completed"),
                "token_usage": Json(usage_data.get("token_usage")),
                "infrastructure_usage": Json(usage_data.get("infrastructure_usage")),
                "token_credits": usage_data["token_credits"],
                "infrastructure_credits": usage_data["infrastructure_credits"],
                "total_credits": usage_data["total_credits"],
                "is_byok": usage_data.get("is_byok", False),
                "credit_exempt": usage_data.get("credit_exempt", False),
                "created_at": usage_data["created_at"],
            },
        )

    if conn:
        async with conn.cursor() as cur:
            await _create(cur)
    else:
        async with pool.get_db_connection() as conn:
            async with conn.cursor() as cur:
                await _create(cur)

    return True


async def get_thread_token_totals(
    conversation_thread_id: str, live_run_id: Optional[str] = None
) -> Optional[Dict[str, int]]:
    """Input and output tokens over every usage row of a thread, and how
    many of the input the providers read from cache.

    Every model call the thread made counts: the main agent's and its
    subagents', on every attempt, including turns an edit or regenerate later
    cut. The main row of ``live_run_id``, the run the caller reports live, is
    left out even when that run settles mid-read, because the client counts
    that run from its stream. None on a failed read, which costs the totals
    rather than the status they ride on.
    """
    conversation_thread_id = normalize_uuid(conversation_thread_id)
    if not conversation_thread_id:
        return None
    try:
        async with pool.get_db_connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT
                        COALESCE(SUM((m.value->>'input_tokens')::bigint), 0)
                            AS input_tokens,
                        COALESCE(SUM((m.value->>'output_tokens')::bigint), 0)
                            AS output_tokens,
                        COALESCE(SUM((m.value->>'cached_tokens')::bigint), 0)
                            AS cached_tokens
                    FROM conversation_usages u,
                         jsonb_each(u.token_usage->'by_model') AS m
                    WHERE u.conversation_thread_id = %(thread_id)s
                      AND jsonb_typeof(u.token_usage->'by_model') = 'object'
                      AND (
                          u.msg_type = 'task'
                          OR %(live_run_id)s::uuid IS NULL
                          OR u.conversation_response_id <> %(live_run_id)s::uuid
                      )
                    """,
                    {
                        "thread_id": conversation_thread_id,
                        "live_run_id": normalize_uuid(live_run_id),
                    },
                )
                row = await cur.fetchone()
                return {
                    "input_tokens": int(row["input_tokens"]),
                    "output_tokens": int(row["output_tokens"]),
                    "cached_tokens": int(row["cached_tokens"]),
                }
    except Exception as e:
        logger.error(f"Error reading thread token totals: {e}")
        return None


class ThreadUsageBreakdown(TypedDict):
    """:func:`get_thread_usage_breakdown`'s row. Each list holds finished
    groups whose keys are the response's field names, rounded to 6 places."""

    tokens: dict[str, int]
    list_value_usd: float
    charged_credits: float
    model_credits: float
    tool_credits: float
    models: list[dict[str, Any]]
    subagents: list[dict[str, Any]]
    services: list[dict[str, Any]]
    paid_services: list[dict[str, Any]]
    threads: list[dict[str, Any]]


# Each model call of the threads is one row of ``calls``: the per-call records
# where a usage row has them, else its by_model entries (older writers), whose
# payer is the row's is_byok and whose cache writes went unrecorded. A row
# with neither adds no call. Non-'task' rows (turns, compacts, briefs between
# turns) are the main agent's, which the breakdown lists under no subagent.
_THREAD_USAGE_SQL = """
WITH thread_rows AS MATERIALIZED (
    SELECT
        u.conversation_usage_id AS row_id,
        u.conversation_thread_id AS thread_id,
        u.user_id = %(caller)s AS mine,
        u.msg_type = 'task' AS is_task,
        CASE WHEN u.msg_type = 'task' THEN u.token_usage->>'task_id' END AS task_id,
        u.token_usage->>'subagent_type' AS subagent_type,
        u.is_byok,
        CASE WHEN jsonb_typeof(u.token_usage->'per_call_costs') = 'array'
             THEN u.token_usage->'per_call_costs' ELSE '[]'::jsonb END AS per_call_costs,
        CASE WHEN jsonb_typeof(u.token_usage->'by_model') = 'object'
             THEN u.token_usage->'by_model' ELSE '{}'::jsonb END AS by_model,
        CASE WHEN jsonb_typeof(u.infrastructure_usage->'services') = 'object'
             THEN u.infrastructure_usage->'services' ELSE '{}'::jsonb END AS services,
        COALESCE(
            u.total_credits,
            COALESCE(u.token_credits, 0) + COALESCE(u.infrastructure_credits, 0)
        ) AS total_credits,
        COALESCE(u.infrastructure_credits, 0) AS infrastructure_credits,
        COALESCE(u.token_usage->>'between_turns' = %(paid_data)s, FALSE) AS paid_data,
        u.created_at
    FROM conversation_usages u
    WHERE u.conversation_thread_id = ANY(%(thread_ids)s::uuid[])
),
recorded_calls AS (
    SELECT
        r.row_id,
        r.thread_id,
        r.mine,
        r.total_credits - r.infrastructure_credits AS row_model_credits,
        r.is_task,
        r.task_id,
        COALESCE(NULLIF(p->>'model_name', ''), 'unknown') AS model,
        -- A record from before calls named their payer was paid as its row
        -- was: a BYOK row that charged nothing for its models, else from the
        -- credits it charged, which the oldest BYOK rows did.
        COALESCE(
            NULLIF(p->>'billing_type', ''),
            CASE WHEN r.is_byok AND r.total_credits - r.infrastructure_credits <= 0
                 THEN 'byok' ELSE 'platform' END
        ) AS billing_type,
        COALESCE((p->>'input_tokens')::numeric, 0) AS input,
        COALESCE((p->>'cached_tokens')::numeric, 0) AS cached,
        -- Older records hold their writes only in the breakdown of a priced call.
        COALESCE(
            (p->>'cache_write_tokens')::numeric,
            COALESCE((p->'breakdown'->'cache_5m_creation'->>'tokens')::numeric, 0)
                + COALESCE((p->'breakdown'->'cache_1h_creation'->>'tokens')::numeric, 0)
        ) AS cache_write,
        COALESCE((p->>'output_tokens')::numeric, 0) AS output,
        COALESCE((p->>'cost')::numeric, 0) AS cost
    FROM thread_rows r
    CROSS JOIN LATERAL jsonb_array_elements(r.per_call_costs) AS p
    UNION ALL
    SELECT
        r.row_id,
        r.thread_id,
        r.mine,
        r.total_credits - r.infrastructure_credits,
        r.is_task,
        r.task_id,
        m.key,
        CASE WHEN r.is_byok AND r.total_credits - r.infrastructure_credits <= 0
             THEN 'byok' ELSE 'platform' END,
        COALESCE((m.value->>'input_tokens')::numeric, 0),
        COALESCE((m.value->>'cached_tokens')::numeric, 0),
        0,
        COALESCE((m.value->>'output_tokens')::numeric, 0),
        COALESCE((m.value->>'total_cost')::numeric, 0)
    FROM thread_rows r
    CROSS JOIN LATERAL jsonb_each(r.by_model) AS m
    WHERE jsonb_array_length(r.per_call_costs) = 0
),
-- A row records what its model calls charged as one sum, at the rate it was
-- written with; each platform call takes its share of that sum by list cost,
-- so a model's charge is what was charged, not a price at today's rate.
-- Another member's call counts in tokens only: who paid for it and what it
-- cost are theirs, so it reads as payer 'member' with no cost or charge.
calls AS (
    SELECT c.thread_id, c.mine, c.is_task, c.task_id, c.model,
           CASE WHEN c.mine THEN c.billing_type ELSE 'member' END AS billing_type,
           c.input, c.cached, c.cache_write, c.output,
           CASE WHEN c.mine THEN c.cost ELSE 0 END AS cost,
           GREATEST(c.input - c.cached - c.cache_write, 0) AS fresh_input,
           c.input + c.output AS tokens,
           CASE WHEN c.mine AND c.billing_type = 'platform' THEN COALESCE(
               c.row_model_credits * c.cost / NULLIF(
                   SUM(c.cost) FILTER (WHERE c.billing_type = 'platform')
                       OVER (PARTITION BY c.row_id),
                   0),
               0) ELSE 0 END AS charged_credits
    FROM recorded_calls c
),
task_calls AS (
    SELECT thread_id, task_id,
           SUM(tokens)::bigint AS tokens,
           ROUND(SUM(cost), 6)::float8 AS list_value_usd,
           array_agg(DISTINCT billing_type ORDER BY billing_type) FILTER (WHERE mine)
               AS billing_types
    FROM calls
    WHERE is_task
    GROUP BY thread_id, task_id
),
task_rows AS (
    SELECT thread_id, task_id,
           COALESCE(ROUND(SUM(total_credits) FILTER (WHERE mine), 6), 0)::float8
               AS charged_credits,
           MIN(created_at) AS first_at,
           MAX(subagent_type) AS subagent_type
    FROM thread_rows
    WHERE is_task AND task_id IS NOT NULL
    GROUP BY thread_id, task_id
),
subagents AS (
    SELECT task_id,
           t.description,
           COALESCE(NULLIF(t.subagent_type, ''), r.subagent_type) AS subagent_type,
           COALESCE(c.tokens, 0) AS tokens,
           r.charged_credits,
           COALESCE(c.list_value_usd, 0) AS list_value_usd,
           COALESCE(c.billing_types, '{}'::text[]) AS billing_types,
           r.first_at
    FROM task_rows r
    LEFT JOIN task_calls c USING (thread_id, task_id)
    LEFT JOIN subagent_tasks t USING (thread_id, task_id)
)
SELECT
    jsonb_build_object(
        'input', ct.input, 'cached', ct.cached, 'cache_write', ct.cache_write,
        'output', ct.output, 'total', ct.total
    ) AS tokens,
    ct.list_value_usd,
    rt.charged_credits,
    rt.model_credits,
    rt.tool_credits,
    (SELECT COALESCE(
        jsonb_agg(m ORDER BY m.tokens DESC, m.model, m.billing_type), '[]'::jsonb)
     FROM (
        SELECT model, billing_type,
               SUM(tokens)::bigint AS tokens,
               ROUND(SUM(cost), 6)::float8 AS list_value_usd,
               ROUND(SUM(charged_credits), 6)::float8 AS charged_credits
        FROM calls
        GROUP BY model, billing_type
    ) m) AS models,
    (SELECT COALESCE(
        jsonb_agg(to_jsonb(s) - 'first_at' ORDER BY s.tokens DESC, s.first_at), '[]'::jsonb)
     FROM subagents s) AS subagents,
    (SELECT COALESCE(jsonb_agg(s ORDER BY s.count DESC, s.name), '[]'::jsonb) FROM (
        SELECT svc.key AS name,
               SUM(COALESCE((svc.value->>'count')::numeric, 0))::bigint AS count
        FROM thread_rows r
        CROSS JOIN LATERAL jsonb_each(r.services) AS svc
        WHERE r.mine AND NOT r.paid_data
        GROUP BY svc.key
    ) s) AS services,
    (SELECT COALESCE(jsonb_agg(d), '[]'::jsonb) FROM (
        SELECT svc.key AS name,
               SUM(COALESCE((svc.value->>'count')::numeric, 0))::bigint AS units,
               ROUND(SUM(r.infrastructure_credits), 6)::float8 AS credits
        FROM thread_rows r
        CROSS JOIN LATERAL jsonb_each(r.services) AS svc
        WHERE r.mine AND r.paid_data
        GROUP BY svc.key
    ) d) AS paid_services,
    (SELECT COALESCE(jsonb_agg(h), '[]'::jsonb) FROM (
        SELECT thread_id,
               COALESCE(c.tokens, 0) AS tokens,
               r.charged_credits,
               r.last_at,
               COALESCE(c.own_value_usd, 0) AS own_value_usd,
               COALESCE(c.billing_types, '{}'::text[]) AS billing_types
        FROM (
            SELECT thread_id,
                   COALESCE(ROUND(SUM(total_credits) FILTER (WHERE mine), 6), 0)::float8
                       AS charged_credits,
                   MAX(created_at) AS last_at
            FROM thread_rows GROUP BY thread_id
        ) r
        LEFT JOIN (
            SELECT thread_id,
                   SUM(tokens)::bigint AS tokens,
                   ROUND(SUM(cost) FILTER (WHERE billing_type NOT IN ('platform', 'member')), 6)
                       ::float8 AS own_value_usd,
                   array_agg(DISTINCT billing_type ORDER BY billing_type) FILTER (WHERE mine)
                       AS billing_types
            FROM calls GROUP BY thread_id
        ) c USING (thread_id)
    ) h) AS threads
FROM (
    SELECT COALESCE(SUM(fresh_input), 0)::bigint AS input,
           COALESCE(SUM(cached), 0)::bigint AS cached,
           COALESCE(SUM(cache_write), 0)::bigint AS cache_write,
           COALESCE(SUM(output), 0)::bigint AS output,
           COALESCE(SUM(tokens), 0)::bigint AS total,
           COALESCE(ROUND(SUM(cost), 6), 0)::float8 AS list_value_usd
    FROM calls
) ct
CROSS JOIN (
    SELECT COALESCE(ROUND(SUM(total_credits), 6), 0)::float8 AS charged_credits,
           COALESCE(ROUND(SUM(total_credits - infrastructure_credits), 6), 0)::float8
               AS model_credits,
           COALESCE(ROUND(SUM(infrastructure_credits) FILTER (WHERE NOT paid_data), 6), 0)
               ::float8 AS tool_credits
    FROM thread_rows
    WHERE mine
) rt
"""


async def get_thread_usage_breakdown(
    thread_ids: Sequence[str], *, caller: str, paid_data_verb: str
) -> ThreadUsageBreakdown:
    """The usage rows of one thread, or of several read as one, summed into
    the groups a breakdown shows: token totals, model calls by (model, payer),
    each subagent task, the agent's tool services, and the paid data calls its
    code made through the relay (rows marked ``between_turns`` =
    ``paid_data_verb``), by the service each row counts. ``threads`` is each
    thread's own share, for those that have rows.

    A shared thread holds rows of several members, each recorded as its
    sender. Tokens count every row; costs, payers and tool and data calls
    count only ``caller``'s, since what another member spent is theirs.

    Summed in the database because a long thread holds thousands of rows,
    each carrying its every call. The planner cannot see how many calls a row
    holds, so it takes the read for a large one and spends longer compiling it
    than running it: hence ``jit`` off.
    """
    async with pool.get_db_connection() as conn:
        async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SET LOCAL jit = off")
            await cur.execute(
                _THREAD_USAGE_SQL,
                {
                    "thread_ids": list(thread_ids),
                    "caller": caller,
                    "paid_data": paid_data_verb,
                },
            )
            return await cur.fetchone()
