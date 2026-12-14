"""The existence cache a send trusts before it writes a thread: a Redis stamp
per workspace and per thread that lets ``ensure_thread_exists`` skip its
reads, and the evictions that keep a deleted row from being taken as there.

Below ``threads_write``, which imports the evictions; ``ensure_thread_exists``
imports the writes it makes when called.
"""

import logging
from typing import Any, Dict, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.utils.thread_stamp import stamped_title

logger = logging.getLogger(__name__)


# Cache key helpers — single source of truth for key format.
# Invalidation sites import these instead of hardcoding the prefix.
_EXISTS_TTL = 86400  # 24h — freshness via explicit invalidation


def ws_exists_key(workspace_id: str) -> str:
    return f"ws_exists:{workspace_id}"


def thread_exists_key(thread_id: str) -> str:
    return f"thread_exists:{thread_id}"


async def forget_workspace_exists(workspace_id: str) -> None:
    """Drop the stamp a thread write trusts in place of the workspace's row,
    once the row is deleted."""
    from src.utils.cache.redis_cache import get_cache_client

    await get_cache_client().delete(ws_exists_key(workspace_id))


async def forget_thread_exists(conversation_thread_id: str) -> None:
    """Drop a deleted thread's cached existence, once its delete committed:
    a send under the id would otherwise take the row for there and skip
    making it."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if cache.enabled and cache.client:
        try:
            await cache.client.delete(thread_exists_key(conversation_thread_id))
        except Exception:
            logger.debug("Evicting a removed thread's existence failed", exc_info=True)


async def ensure_thread_exists(
    workspace_id: str,
    conversation_thread_id: str,
    user_id: str,
    initial_query: str,
    initial_status: str = "in_progress",
    external_id: Optional[str] = None,
    platform: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
    subagents_allowed: Optional[bool] = None,
    resume: bool = True,
    handed_off_from: Optional[str] = None,
) -> bool:
    """
    Ensure conversation_threads row exists before workflow starts.

    Uses a single database connection for all operations to reduce connection churn.
    Workspace must already exist (created via POST /workspaces).

    Args:
        workspace_id: Workspace ID (must exist)
        conversation_thread_id: Thread ID to create/resume
        user_id: User ID for logging
        initial_query: Initial query text (used as thread title)
        initial_status: Initial thread status
        external_id: Optional external thread identifier (e.g. "chat_id:topic_id")
        platform: Optional platform identifier (e.g. "telegram", "slack")
        metadata: Optional thread metadata (see create_thread; e.g. origin
            provenance). Applied only when this call creates the row —
            resume never rewrites it.
        subagents_allowed: Applied only when this call creates the row;
            None, or the side the owner's default is on, follows the default.
        resume: Whether an existing row takes ``initial_status``. False for a
            send that makes the thread ahead of its admission, which may yet
            be refused and must leave a thread it found as it was.
        handed_off_from: The thread an agent sent this one its first
            message from, as the request names it; applied only when this
            call creates the row (see create_thread).

    Returns:
        True if this call created the thread row, False if it already existed.
    """
    from src.server.database.conversation.threads_write import (
        HandedOff,
        create_thread,
        update_thread_status,
    )
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()

    # Pre-flight cache reads — no DB connection needed on full cache hit
    ws_key = ws_exists_key(workspace_id)
    thread_key = thread_exists_key(conversation_thread_id)
    ws_cached = False
    thread_cached = False
    if cache.enabled and cache.client:
        try:
            ws_cached = (await cache.client.get(ws_key)) == b"1"
        except Exception:
            pass
        try:
            thread_cached = (await cache.client.get(thread_key)) == b"1"
        except Exception:
            pass

    # Fast path: both cached and thread exists → just update status, no pool checkout
    # needed for existence checks
    if ws_cached and thread_cached:
        if resume:
            await update_thread_status(conversation_thread_id, initial_status)
            logger.debug(
                f"Resumed thread {conversation_thread_id}, updated status to {initial_status}"
            )
        return False

    # Slow path: at least one cache miss — need a connection.
    #
    # Existence stamps are collected here and written after the connection is
    # released. A blocking cache pool queues instead of failing, so a Redis
    # stall inside this block would hold a Postgres connection for the whole
    # acquire timeout — turning Redis contention into Postgres exhaustion for
    # endpoints that never touch Redis. The stamps are pure cache warming and
    # have no ordering relationship to the transaction.
    stamp_exists: list[str] = []
    async with pool.get_db_connection() as conn:
        # Step 1: Verify workspace exists
        if not ws_cached:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT workspace_id FROM workspaces WHERE workspace_id = %s
                """,
                    (workspace_id,),
                )
                workspace = await cur.fetchone()

            if not workspace:
                raise ValueError(
                    f"Workspace {workspace_id} does not exist. Create it first via POST /workspaces"
                )
            stamp_exists.append(ws_key)

        # Step 2: Check if thread already exists
        thread_exists = thread_cached
        if not thread_cached:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT conversation_thread_id FROM conversation_threads WHERE conversation_thread_id = %s
                """,
                    (conversation_thread_id,),
                )
                thread_exists = await cur.fetchone()

        # Step 3: Create thread if it doesn't exist
        created = False
        if not thread_exists:
            title = stamped_title(initial_query) if initial_query else None
            await create_thread(
                conversation_thread_id=conversation_thread_id,
                workspace_id=workspace_id,
                current_status=initial_status,
                title=title,
                external_id=external_id,
                platform=platform,
                metadata=metadata,
                subagents_allowed=subagents_allowed,
                bot=HandedOff(handed_off_from, user_id) if handed_off_from else None,
                conn=conn,
            )
            # Cache the new thread's existence
            stamp_exists.append(thread_key)
            created = True
        else:
            # Thread exists (resume scenario), update status
            if resume:
                await update_thread_status(
                    conversation_thread_id, initial_status, conn=conn
                )
                logger.debug(
                    f"Resumed thread {conversation_thread_id}, updated status to {initial_status}"
                )
            # Cache thread existence on resume too (in case cache was cold)
            if not thread_cached:
                stamp_exists.append(thread_key)

    if stamp_exists and cache.enabled and cache.client:
        for key in stamp_exists:
            try:
                await cache.client.set(key, b"1", ex=_EXISTS_TTL)
            except Exception:
                pass
    return created
