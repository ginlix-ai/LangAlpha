"""Agent messages (SQL layer): what a send reads to check its reach, and the
outbox jobs that deliver a message and an automation's stop notice.

No table of its own: the outbox job is the message's record. It carries the
text, names the sending thread, and its status says whether a turn took it
in. Both jobs sit on the receiving thread's own chain, as a subagent's
report does, so a live turn takes them in before its next model call and
an idle thread gets a hidden turn.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Mapping, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.conversation._sql import (
    CURRENT_HANDLE_JOIN,
    bot_conversation,
    any_conversation_of,
    conversation_of,
    not_side_chat,
)
from src.server.database.conversation.thread_reach import personal_workspace_sql
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid

#: Another agent's message to a thread.
AGENT_MESSAGE_HOOK = "agent_message"
#: An automation switched off, told to the thread that saved it.
AUTOMATION_STOPPED_HOOK = "automation_stopped"

#: Whether the job ``o``'s thread can still take a turn: not archived, and
#: its workspace not deleted. A deleted thread takes its jobs with it.
RECEIVER_OWED_SQL = """EXISTS (
    SELECT 1 FROM conversation_threads rt
    JOIN workspaces rw ON rw.workspace_id = rt.workspace_id
    WHERE rt.conversation_thread_id = o.conversation_thread_id
      AND rt.archived_at IS NULL AND rw.status <> 'deleted'
)"""

# Both jobs are written due by their payload (``_outbox_sql.PAYLOAD_DUE_TYPES``),
# so a build from before them, still draining across a deploy, never claims one.
_DUE_BY_PAYLOAD_SQL = (
    "'infinity'::timestamptz, %(payload)s::jsonb || jsonb_build_object('due_at', NOW())"
)

#: How far back :func:`has_messaged` looks: the outbox keeps a closed job
#: this long (``RETENTION_SECONDS``).
_SENDERS_KEPT = "interval '7 days'"

# A thread the user may be sent to: theirs, in a personal workspace, not
# archived, its workspace not deleted, and not a side chat its parent's
# deletion closed, which takes no turn. ``%(user)s`` names the user. The same
# rule as ``services.agent_messages.place_refusal``, which weighs one row.
_RECEIVER_SQL = f"""t.archived_at IS NULL AND w.status <> 'deleted'
    AND (t.metadata->'fork'->>'closed') IS DISTINCT FROM 'true'
    AND w.user_id = %(user)s AND {personal_workspace_sql('w.workspace_id')}"""


# The thread whose agent started this one (``la threads new`` or a hand-off
# stamps it on the thread it creates), null for one a person started.
_STARTED_BY = """CASE WHEN t.metadata->'origin'->>'type' = 'agent'
    THEN t.metadata->'origin'->>'id' END"""


# A thread as a send weighs it (``services.agent_messages.place_refusal``),
# for every read that hands rows to that check, with the bot whose
# conversation it is (null for any other thread). Read FROM ``_THREAD_FROM``.
_THREAD_COLUMNS = f"""t.conversation_thread_id::text AS thread_id, t.title,
    t.archived_at, w.workspace_id::text AS workspace_id,
    w.user_id, w.name AS workspace_name, w.status AS workspace_status,
    (t.metadata->'fork'->>'closed') IS NOT DISTINCT FROM 'true' AS side_chat_closed,
    {personal_workspace_sql('w.workspace_id')} AS personal,
    tb.bot_id::text AS bot_id, tb.name AS bot_name, tb.handle AS bot_handle,
    t.bot_chat_id::text AS bot_chat_id,
    {_STARTED_BY} AS started_by"""
#: The joins ``_THREAD_COLUMNS`` reads, after ``conversation_threads t``.
_THREAD_JOINS = f"""JOIN workspaces w ON w.workspace_id = t.workspace_id
    LEFT JOIN bots tb ON {any_conversation_of('tb.bot_id')} AND t.bot_member_id IS NULL"""


async def read_thread(thread_id: str) -> Optional[dict[str, Any]]:
    """A thread as a send weighs it: its owner, title, workspace (name,
    status), whether it is archived or a closed side chat, whether its
    workspace is personal, the thread whose agent started it, and the bot
    whose conversation it is (``bot_id``, ``bot_name``, ``bot_handle``; null
    for any other thread and for a private chat with a workspace bot), with
    the group chat a workspace bot's is for (``bot_chat_id``). None for no
    such thread."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return None
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_THREAD_COLUMNS}
                FROM conversation_threads t
                {_THREAD_JOINS}
                WHERE t.conversation_thread_id = %s
                """,
                (thread_id,),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def read_reached_bots(
    user_id: str, *, sender_thread_id: str, workspace_id: Optional[str]
) -> list[dict[str, Any]]:
    """The user's bots whose conversation a send reaches, oldest first, never
    the one whose conversation is ``sender_thread_id``, only
    ``workspace_id``'s when it is given: each one's ``handle``, ``name`` and
    ``description``, with that conversation as :func:`read_thread` reads
    it."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT b.handle, b.name, b.description, {_THREAD_COLUMNS}
                FROM bots b
                JOIN conversation_threads t ON {conversation_of('b.bot_id')}
                {_THREAD_JOINS}
                WHERE b.user_id = %(user)s AND {_RECEIVER_SQL}
                  AND t.conversation_thread_id <> %(sender)s::uuid
                  AND (%(workspace)s::uuid IS NULL
                       OR t.workspace_id = %(workspace)s::uuid)
                ORDER BY b.created_at, b.bot_id
                """,
                {"user": user_id, "sender": sender_thread_id, "workspace": workspace_id},
            )
            return [dict(row) for row in await cur.fetchall()]


#: Where :func:`read_reached_page` puts a thread: started by the asker, the
#: one that started the asker, then the rest.
STARTED_HERE, STARTED_ASKER, OTHER = 0, 1, 2


async def read_reached_page(
    user_id: str,
    *,
    sender_thread_id: str,
    started_by: Optional[str],
    workspace_id: Optional[str],
    limit: int,
    offset: int,
) -> tuple[list[dict[str, Any]], int]:
    """One page of the user's threads a send reaches, never
    ``sender_thread_id`` nor a bot's conversation, and how many there are in
    all (0 for a page past the end). Each row is as :func:`read_thread` reads
    it, with its current ``handle``, ``updated_at`` and ``place``: first
    (``STARTED_HERE``) the threads ``sender_thread_id`` started, then
    (``STARTED_ASKER``) ``started_by``, the thread that started it, then
    (``OTHER``) the rest by workspace, the workspace with the latest active
    thread first; latest active first within each part and workspace.
    ``workspace_id`` keeps one workspace's. A side chat still in its
    parent's panel is left out, as thread lists leave it out."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT r.*, count(*) OVER () AS total FROM (
                    SELECT {_THREAD_COLUMNS}, t.updated_at, h.handle,
                        CASE WHEN {_STARTED_BY} = %(sender_text)s THEN {STARTED_HERE}
                             WHEN t.conversation_thread_id::text = %(started_by)s
                                 THEN {STARTED_ASKER}
                             ELSE {OTHER} END AS place
                    FROM conversation_threads t
                    {_THREAD_JOINS}
                    {CURRENT_HANDLE_JOIN}
                    WHERE {_RECEIVER_SQL}
                      AND t.conversation_thread_id <> %(sender)s::uuid
                      AND ({bot_conversation('t')}) IS NOT TRUE
                      AND {not_side_chat('t')}
                      AND (%(workspace)s::uuid IS NULL
                           OR t.workspace_id = %(workspace)s::uuid)
                ) r
                ORDER BY r.place,
                    CASE WHEN r.place = {OTHER} THEN max(r.updated_at)
                        OVER (PARTITION BY r.place, r.workspace_id) END DESC,
                    CASE WHEN r.place = {OTHER} THEN r.workspace_id END,
                    r.updated_at DESC, r.thread_id DESC
                LIMIT %(limit)s OFFSET %(offset)s
                """,
                {
                    "user": user_id,
                    "sender": sender_thread_id,
                    "sender_text": sender_thread_id,
                    "started_by": started_by,
                    "workspace": workspace_id,
                    "limit": limit,
                    "offset": offset,
                },
            )
            rows = [dict(row) for row in await cur.fetchall()]
    return rows, (rows[0]["total"] if rows else 0)


async def has_messaged(sender_thread_id: str, receiver_thread_id: str) -> bool:
    """Whether ``sender_thread_id`` sent ``receiver_thread_id`` a message
    lately."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT EXISTS (
                    SELECT 1 FROM hook_outbox
                    WHERE conversation_thread_id = %s AND hook_type = %s
                      AND payload->>'sender_thread_id' = %s
                      AND created_at > NOW() - {_SENDERS_KEPT}
                )
                """,
                (receiver_thread_id, AGENT_MESSAGE_HOOK, sender_thread_id),
            )
            row = await cur.fetchone()
            return bool(row and row[0])


async def delivered_by_runs(
    sender_thread_id: str, receiver_thread_id: str, run_ids: list[str]
) -> set[str]:
    """The ids of the messages ``run_ids`` on ``sender_thread_id`` sent to
    ``receiver_thread_id`` that reached it: done with the run that took it
    in (``steered_run_id``, kept once that run's step reading it began) or
    the turn it opened (``dispatched_run_id``) once that turn completed, since
    one that failed before its first step never read it. A message still parked, one that died, and one closed unread
    (its thread was archived as it drained) are left out: one the thread
    never read cannot stand in for a report."""
    if not run_ids:
        return set()
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT payload->>'message_id' FROM hook_outbox
                WHERE conversation_thread_id = %s AND hook_type = %s
                  AND payload->>'sender_thread_id' = %s
                  AND payload->>'sent_by_run_id' = ANY(%s)
                  AND status = 'done'
                  AND (
                      payload ? 'steered_run_id'
                      OR EXISTS (
                          SELECT 1 FROM conversation_responses r
                          WHERE r.conversation_response_id = (payload->>'dispatched_run_id')::uuid
                            AND r.status = 'completed'
                      )
                  )
                """,
                (receiver_thread_id, AGENT_MESSAGE_HOOK, sender_thread_id, list(run_ids)),
            )
            return {row[0] for row in await cur.fetchall() if row[0]}


async def still_going_by_runs(
    sender_thread_id: str, receiver_thread_id: str, run_ids: list[str]
) -> bool:
    """Whether a message ``run_ids`` sent from ``sender_thread_id`` to
    ``receiver_thread_id`` is still on its way: written, and neither
    delivered nor dead."""
    if not run_ids:
        return False
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM hook_outbox
                    WHERE conversation_thread_id = %s AND hook_type = %s
                      AND payload->>'sender_thread_id' = %s
                      AND payload->>'sent_by_run_id' = ANY(%s)
                      AND status IN ('pending', 'claimed')
                )
                """,
                (receiver_thread_id, AGENT_MESSAGE_HOOK, sender_thread_id, list(run_ids)),
            )
            row = await cur.fetchone()
            return bool(row and row[0])


def _message_key(message_id: str) -> str:
    return f"{AGENT_MESSAGE_HOOK}:{message_id}"


@dataclass(frozen=True)
class Written:
    """A message as its first write left it: the thread it went to, the
    report-back it was sent with (``report_back`` in its payload, as
    ``services.agent_messages`` words it; None for a send that asked for
    none), the mark of the send attempt that wrote it, the account it was
    sent for, and the thread that sent it."""

    thread_id: str
    report_back: Optional[str] = None
    attempt: Optional[str] = None
    user_id: Optional[str] = None
    sender_thread_id: Optional[str] = None


async def written(message_id: str) -> Optional[Written]:
    """The message ``message_id`` as its first write left it, or None while
    it is not written. A retry is answered from this, whatever its own
    attempt resolved."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT conversation_thread_id::text, payload->>'report_back',"
                " payload->>'attempt', payload->>'user_id',"
                " payload->>'sender_thread_id' FROM hook_outbox"
                " WHERE idempotency_key = %s LIMIT 1",
                (_message_key(message_id),),
            )
            row = await cur.fetchone()
            return Written(*row) if row else None


async def mark_as_report(message_ids: list[str], *, cur=None) -> None:
    """Mark messages as the report of the hand-off they closed, which the
    sender's slip shows (``as_report``). On ``cur``, the caller's transaction,
    when given."""
    if not message_ids:
        return
    sql = """
        UPDATE hook_outbox
        SET payload = COALESCE(payload, '{}'::jsonb) || '{"as_report": true}'::jsonb
        WHERE idempotency_key = ANY(%s) AND hook_type = %s
        """
    params = ([_message_key(m) for m in message_ids], AGENT_MESSAGE_HOOK)
    if cur is not None:
        await cur.execute(sql, params)
        return
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as own:
            await own.execute(sql, params)


async def get_owned_messages(message_ids: list[str], user_id: str) -> list[dict[str, Any]]:
    """Messages by id, the user's own only: ``{message_id, thread_id (the
    receiver), as_report, turn_index}``. A message is known while its job
    lives, which the outbox purges 7 days after it settles; unknown ones are
    absent.

    ``turn_index`` is the receiving thread's turn that holds the message, or
    None until it is delivered: the hidden turn it opened (its query row's
    ``report_source``), else, for one a live turn took in as a steer, the turn
    of the run that read it (``steered_run_id``, kept once the job closes)."""
    keys = [_message_key(m) for m in (normalize_uuid(i) for i in message_ids) if m]
    if not keys:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT o.payload->>'message_id' AS message_id,
                       o.conversation_thread_id::text AS thread_id,
                       COALESCE((o.payload->>'as_report')::boolean, false) AS as_report,
                       COALESCE(own.turn_index, steered.turn_index) AS turn_index
                FROM hook_outbox o
                JOIN conversation_threads t
                  ON t.conversation_thread_id = o.conversation_thread_id
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                LEFT JOIN LATERAL (
                    SELECT q.turn_index FROM conversation_queries q
                    WHERE q.conversation_thread_id = o.conversation_thread_id
                      AND q.metadata->'report_source'->>'kind' = %(hook)s
                      AND q.metadata->'report_source'->>'message_id' = o.payload->>'message_id'
                    ORDER BY q.turn_index LIMIT 1
                ) own ON true
                LEFT JOIN LATERAL (
                    SELECT r.turn_index FROM conversation_responses r
                    WHERE o.status = 'done'
                      AND r.conversation_thread_id = o.conversation_thread_id
                      AND r.conversation_response_id::text = o.payload->>'steered_run_id'
                ) steered ON true
                WHERE o.idempotency_key = ANY(%(keys)s) AND o.hook_type = %(hook)s
                  AND w.user_id = %(user)s
                """,
                {"keys": keys, "hook": AGENT_MESSAGE_HOOK, "user": user_id},
            )
            return [dict(row) for row in await cur.fetchall()]


#: How a write went: ``written``; ``duplicate``, a retried send of a
#: ``message_id`` already written, which writes nothing more; or
#: ``no_receiver``, the thread can no longer take it (gone, archived, its
#: workspace deleted, or no longer the user's personal one) since it was read.
Enqueued = Literal["written", "duplicate", "no_receiver"]


async def enqueue_agent_message(
    *, receiver_thread_id: str, user_id: str, message_id: str, payload: Mapping[str, Any]
) -> Enqueued:
    """Write the message's job on the receiving thread's chain."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                WITH receiver AS (
                    SELECT t.conversation_thread_id FROM conversation_threads t
                    JOIN workspaces w ON w.workspace_id = t.workspace_id
                    WHERE t.conversation_thread_id = %(thread)s AND {_RECEIVER_SQL}
                ),
                written AS (
                    INSERT INTO hook_outbox (
                        run_id, conversation_thread_id, hook_type,
                        ordering_key, idempotency_key, created_at,
                        next_retry_at, payload
                    )
                    SELECT NULL, conversation_thread_id, %(hook)s,
                           conversation_thread_id::text, %(key)s, NOW(),
                           {_DUE_BY_PAYLOAD_SQL}
                    FROM receiver
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING 1
                )
                SELECT EXISTS (SELECT 1 FROM receiver),
                       EXISTS (SELECT 1 FROM written)
                """,
                {
                    "thread": receiver_thread_id,
                    "user": user_id,
                    "hook": AGENT_MESSAGE_HOOK,
                    "payload": SafeJson(dict(payload)),
                    "key": _message_key(message_id),
                },
            )
            row = await cur.fetchone()
    if not (row and row[0]):
        return "no_receiver"
    return "written" if row[1] else "duplicate"


async def enqueue_automation_stopped(cur, automation: Mapping[str, Any]) -> None:
    """The stop notice of an automation just switched off, on the
    transaction (``cur``) that switched it off, to the thread it was saved
    from. Nothing when that thread can no longer take a turn, or is not the
    automation owner's own: the save wrote the id, and a send is never made
    to another's thread."""
    import uuid

    thread_id = normalize_uuid(automation.get("saved_from_thread_id"))
    if thread_id is None:
        return
    automation_id = str(automation["automation_id"])
    # This switch-off's notice says more than an earlier one still waiting
    # (its thread busy, its computer away, the automation resumed and
    # stopped again since): that one is closed unsent. One a live turn
    # already holds is being read and stays.
    await cur.execute(
        """
        UPDATE hook_outbox
        SET status = 'done', completed_at = NOW(), next_retry_at = NULL
        WHERE conversation_thread_id = %s AND hook_type = %s AND status = 'pending'
          AND payload->>'automation_id' = %s
          AND NOT (payload ? 'steered_run_id')
        """,
        (thread_id, AUTOMATION_STOPPED_HOOK, automation_id),
    )
    await cur.execute(
        f"""
        INSERT INTO hook_outbox (
            run_id, conversation_thread_id, hook_type,
            ordering_key, idempotency_key, created_at,
            next_retry_at, payload
        )
        SELECT NULL, t.conversation_thread_id, %(hook)s,
               t.conversation_thread_id::text, %(key)s, NOW(),
               {_DUE_BY_PAYLOAD_SQL}
        FROM conversation_threads t
        JOIN workspaces w ON w.workspace_id = t.workspace_id
        WHERE t.conversation_thread_id = %(thread)s AND {_RECEIVER_SQL}
        ON CONFLICT (idempotency_key) DO NOTHING
        """,
        {
            "hook": AUTOMATION_STOPPED_HOOK,
            "thread": thread_id,
            "user": automation["user_id"],
            # One per switch-off: the switch-off is one transition, which
            # only the transaction writing it makes.
            "key": f"{AUTOMATION_STOPPED_HOOK}:{automation_id}:{uuid.uuid4()}",
            "payload": SafeJson(
                {
                    "automation_id": automation_id,
                    "user_id": str(automation["user_id"]),
                    "name": automation.get("name") or "",
                    "file_name": automation.get("file_name") or "",
                    "reason": automation["disable_reason"],
                    "failures": automation.get("failure_count"),
                }
            ),
        },
    )


async def automation_still_stopped(automation_id: str) -> bool:
    """Whether the automation is still switched off, which its stop notice
    is about; a resume, or a delete, since owes no notice."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT status = 'disabled' FROM automations WHERE automation_id = %s",
                (automation_id,),
            )
            row = await cur.fetchone()
            return bool(row and row[0])


async def close_resumed_held_stops(job_ids: list[str], run_id: str) -> list[str]:
    """Close the stop notices ``run_id`` just held whose automation was
    resumed or deleted between the offer's read and the hold; returns the
    ids closed. The verdict was read before the hold, and a resume says more
    than the notice would (``close_unowed_held_alerts`` does the same for
    alerts)."""
    if not job_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE hook_outbox o
                SET status = 'done', completed_at = NOW(), next_retry_at = NULL
                WHERE o.hook_outbox_id = ANY(%s::uuid[])
                  AND o.hook_type = %s AND o.status = 'pending'
                  AND o.payload->>'steered_run_id' = %s::text
                  AND NOT EXISTS (
                      SELECT 1 FROM automations a
                      WHERE a.automation_id = (o.payload->>'automation_id')::uuid
                        AND a.status = 'disabled'
                  )
                RETURNING o.hook_outbox_id
                """,
                ([str(i) for i in job_ids], AUTOMATION_STOPPED_HOOK, run_id),
            )
            return [str(r[0]) for r in await cur.fetchall()]
