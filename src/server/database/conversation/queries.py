"""conversation_queries: turn allocation and the idempotent user-message write."""

import logging
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any, Tuple

from psycopg.rows import dict_row

from src.server.contracts.turn_kinds import KNOWN_QUERY_TYPES
from src.server.database import pool
from src.server.database.conversation import errors
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid, strip_pg_nul_str

logger = logging.getLogger(__name__)


async def get_latest_turn_index(conversation_thread_id: str) -> Optional[int]:
    """Highest persisted turn_index for a thread; None when it has no turns.

    Read failures also return None — callers treat it as "no signal", so a DB
    blip degrades to the pre-signal behavior instead of failing the status read.
    """
    conversation_thread_id = normalize_uuid(conversation_thread_id)
    if not conversation_thread_id:
        return None
    try:
        async with pool.get_db_connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT MAX(turn_index) AS latest_turn_index
                    FROM conversation_queries
                    WHERE conversation_thread_id = %s
                """,
                    (conversation_thread_id,),
                )
                result = await cur.fetchone()
                return result["latest_turn_index"] if result else None
    except Exception as e:
        logger.error(f"Error reading latest turn index: {e}")
        return None


async def get_query_turn_indexes(conversation_thread_id: str) -> List[int]:
    """Every persisted turn_index of a thread, ascending.

    Raises on a failed read: the caller names turns for a fork that deletes
    rows, and an empty answer would name them wrong.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT DISTINCT turn_index
                FROM conversation_queries
                WHERE conversation_thread_id = %s
                ORDER BY turn_index
            """,
                (conversation_thread_id,),
            )
            return [row["turn_index"] for row in await cur.fetchall()]


async def recent_turn_models(conversation_thread_id: str, limit: int = 50) -> List[str]:
    """The models the thread's newest turns ran, newest first, as each
    turn's query recorded it (``metadata.llm_model``). A failed read is
    empty: the caller falls back to another model."""
    try:
        async with pool.get_db_connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT metadata->>'llm_model' AS llm_model
                    FROM conversation_queries
                    WHERE conversation_thread_id = %s AND metadata ? 'llm_model'
                    ORDER BY turn_index DESC, created_at DESC
                    LIMIT %s
                """,
                    (conversation_thread_id, limit),
                )
                return [row["llm_model"] for row in await cur.fetchall() if row["llm_model"]]
    except Exception:
        logger.warning(f"Reading the models of thread {conversation_thread_id}'s turns failed", exc_info=True)
        return []


async def get_query_at_turn(
    conversation_thread_id: str, turn_index: int
) -> Optional[Dict[str, Any]]:
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    conversation_query_id, conversation_thread_id, turn_index, content, type,
                    feedback_action, metadata, created_at
                FROM conversation_queries
                WHERE conversation_thread_id = %s AND turn_index = %s
            """,
                (conversation_thread_id, turn_index),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def create_query(
    conversation_query_id: str,
    conversation_thread_id: str,
    turn_index: int,
    content: str,
    query_type: str,
    feedback_action: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
    created_at: Optional[datetime] = None,
    conn=None,
    idempotent: bool = True,
) -> Dict[str, Any]:
    """
    Create a query entry.

    Args:
        conversation_query_id: Query ID
        conversation_thread_id: Thread ID
        turn_index: Turn index
        content: Query content
        query_type: Query type
        feedback_action: Optional feedback action
        metadata: Optional metadata
        created_at: Optional timestamp
        conn: Optional database connection to reuse
        idempotent: If True, use ON CONFLICT DO UPDATE for safe retries
    """
    # The column checks only the shape of a type, so what this server writes
    # is held to what it can draw back.
    if query_type not in KNOWN_QUERY_TYPES:
        raise ValueError(f"query type {query_type!r} is not one this server writes")
    if created_at is None:
        created_at = datetime.now(timezone.utc)

    # Sanitize user-typed input — `content` is a TEXT column, `metadata` is JSONB.
    # User can paste anything (binary copy/paste, terminal escapes), so adversarial
    # NUL bytes are realistic here. Strip once so all code paths below see clean data.
    content = strip_pg_nul_str(content)

    params = (
        conversation_query_id,
        conversation_thread_id,
        turn_index,
        content,
        query_type,
        feedback_action,
        SafeJson(metadata or {}),
        created_at,
    )

    async def _insert(cur) -> Dict[str, Any]:
        if idempotent:
            # Idempotent: ON CONFLICT DO UPDATE for safe retries. The WHERE
            # clause gates the UPDATE on content equality so a legitimate
            # retry-of-same-content (HITL resume, network retry) succeeds
            # silently while a concurrent different-content INSERT collision
            # (worker race that bypassed the in-process admission lock)
            # produces no RETURNING row — we surface QueryConflictError
            # instead of letting ON CONFLICT DO UPDATE silently overwrite
            # the loser's row.
            await cur.execute(
                """
                INSERT INTO conversation_queries (
                    conversation_query_id, conversation_thread_id, turn_index, content, type,
                    feedback_action, metadata, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (conversation_thread_id, turn_index) DO UPDATE
                SET content = EXCLUDED.content,
                    type = EXCLUDED.type,
                    feedback_action = EXCLUDED.feedback_action,
                    metadata = EXCLUDED.metadata,
                    created_at = EXCLUDED.created_at
                WHERE conversation_queries.content IS NOT DISTINCT FROM EXCLUDED.content
                RETURNING conversation_query_id, conversation_thread_id, turn_index, content, type,
                          feedback_action, metadata, created_at
            """,
                params,
            )
            result = await cur.fetchone()
            if result is None:
                await cur.execute(
                    "SELECT content FROM conversation_queries "
                    "WHERE conversation_thread_id = %s AND turn_index = %s",
                    (conversation_thread_id, turn_index),
                )
                existing = await cur.fetchone()
                raise errors.QueryConflictError(
                    thread_id=conversation_thread_id,
                    turn_index=turn_index,
                    existing_content=(existing or {}).get("content"),
                )
        else:
            # Non-idempotent: fail on conflict
            await cur.execute(
                """
                INSERT INTO conversation_queries (
                    conversation_query_id, conversation_thread_id, turn_index, content, type,
                    feedback_action, metadata, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING conversation_query_id, conversation_thread_id, turn_index, content, type,
                          feedback_action, metadata, created_at
            """,
                params,
            )
            result = await cur.fetchone()
        logger.debug(
            f"[conversation_db] create_query query_id={conversation_query_id} thread_id={conversation_thread_id} turn_index={turn_index} type={query_type}"
        )
        return dict(result)

    try:
        if conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                return await _insert(cur)
        async with pool.get_db_connection() as new_conn:
            async with new_conn.cursor(row_factory=dict_row) as cur:
                return await _insert(cur)
    except Exception as e:
        logger.error(f"Error creating query: {e}")
        raise


async def set_run_query_metadata(
    conn, run_id: str, key: str, value: Any, *, keep_null: bool = False
) -> None:
    """Set one key of the metadata on the query row of ``run_id``'s turn, on
    ``conn``, so a START transaction can correct what it inserted; None
    removes the key, or with ``keep_null`` stores a JSON null, which says the
    key was cleared rather than never set."""
    if value is None and not keep_null:
        update, params = "COALESCE(q.metadata, '{}'::jsonb) - %s", (key,)
    else:
        update = "jsonb_set(COALESCE(q.metadata, '{}'::jsonb), ARRAY[%s], %s::jsonb)"
        params = (key, SafeJson(value))
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE conversation_queries q
            SET metadata = {update}
            FROM conversation_responses r
            WHERE r.conversation_response_id::text = %s
              AND q.conversation_thread_id = r.conversation_thread_id
              AND q.turn_index = r.turn_index
            """,
            (*params, run_id),
        )


async def get_run_query_metadata(run_id: str, key: str) -> Tuple[bool, Any]:
    """Whether the metadata on the query row of ``run_id``'s turn holds
    ``key``, and its value: ``(True, None)`` is a JSON null."""
    async with pool.get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            SELECT COALESCE(q.metadata ? %s, false), q.metadata -> %s
            FROM conversation_queries q
            JOIN conversation_responses r
              ON q.conversation_thread_id = r.conversation_thread_id
             AND q.turn_index = r.turn_index
            WHERE r.conversation_response_id::text = %s
            """,
            (key, key, run_id),
        )
        row = await cur.fetchone()
    return (bool(row[0]), row[1]) if row else (False, None)


async def get_queries_for_thread(
    conversation_thread_id: str, limit: Optional[int] = None, offset: int = 0
) -> Tuple[List[Dict[str, Any]], int]:
    """Get queries for a thread."""
    try:
        async with pool.get_db_connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                # Get total count
                await cur.execute(
                    """
                    SELECT COUNT(*) as total
                    FROM conversation_queries
                    WHERE conversation_thread_id = %s
                """,
                    (conversation_thread_id,),
                )

                total_result = await cur.fetchone()
                total_count = total_result["total"]

                # Get queries
                if limit:
                    await cur.execute(
                        """
                        SELECT
                            conversation_query_id, conversation_thread_id, turn_index, content, type,
                            feedback_action, metadata, created_at
                        FROM conversation_queries
                        WHERE conversation_thread_id = %s
                        ORDER BY turn_index ASC
                        LIMIT %s OFFSET %s
                    """,
                        (conversation_thread_id, limit, offset),
                    )
                else:
                    await cur.execute(
                        """
                        SELECT
                            conversation_query_id, conversation_thread_id, turn_index, content, type,
                            feedback_action, metadata, created_at
                        FROM conversation_queries
                        WHERE conversation_thread_id = %s
                        ORDER BY turn_index ASC
                    """,
                        (conversation_thread_id,),
                    )

                queries = await cur.fetchall()
                return [dict(row) for row in queries], total_count

    except Exception as e:
        logger.error(f"Error getting queries for thread: {e}")
        raise
