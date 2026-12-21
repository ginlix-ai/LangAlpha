"""The calls to a workspace bot, across the group chats one viewer reaches.

Three statements a page, whatever it holds: the page itself, already
narrowed to the workspaces the viewer reaches so a page is never short nor
its cursor a hint of a chat they cannot open, what became of each call, and
the answers.

What became of a call is read from the call: the run that took it
(``thread_post_calls.run_id``, the run that took it over once a restart cut
that one) or its refusal. Its job, which is kept about
a week (``outbox.purge_terminal_jobs``), only says whether a call no run has
taken still waits, so a call reads the same once its job is gone.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from typing import Any, Literal, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.conversation._sql import chat_conversation_of, current_handle
from src.server.database.runs.hook_jobs import MENTION_FALLBACK_HOOK, MENTION_RUN_META
from src.server.database.runs.outbox_alerts import REVIVED_WITHIN, revivable_sql
from src.server.database.runs.restart_resume import resume_due_sql
from src.server.database.thread_posts import in_place_sql, mention_key

#: ``queued`` until a turn takes the call, ``dropped`` when none ever did or
#: will.
CallStatus = Literal["queued", "running", "answered", "failed", "dropped"]


def _files(post: str) -> str:
    return (
        "COALESCE((SELECT jsonb_agg(jsonb_build_object('file_id', f.file_id::text,"
        " 'name', f.name, 'mime_type', f.mime_type, 'size', f.size) ORDER BY f.ordinal)"
        f" FROM thread_post_files f WHERE f.post_id = {post}.post_id), '[]'::jsonb)"
    )


async def page(
    bot_id: str, workspace_ids: Collection[str], *, before: Optional[int], limit: int
) -> list[dict[str, Any]]:
    """The newest ``limit`` calls to ``bot_id`` in the live group chats of
    ``workspace_ids``, before the ``post_seq`` ``before``, newest first, each
    with its ``status``, its ``answers`` and ``conversation_id``, the thread
    its work ran in while the bot still answers that chat there."""
    if not workspace_ids:
        return []
    async with (
        pool.get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=dict_row) as cur,
    ):
        # One snapshot: a job closed between the statements would otherwise
        # leave its call with neither a run nor an open job, which is dropped.
        await cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        await cur.execute(
            f"""
            SELECT p.post_id::text AS post_id, p.post_seq, p.number, p.created_at, p.text,
                   p.user_id AS caller_id, u.name AS caller_name,
                   p.parent_post_id::text AS parent_post_id,
                   {_files("p")} AS files, k.refusal IS NOT NULL AS refused,
                   k.run_id::text AS run_id,
                   t.conversation_thread_id::text AS thread_id, t.title,
                   {current_handle("t")} AS handle,
                   w.workspace_id::text AS workspace_id, w.name AS workspace_name,
                   conv.conversation_thread_id::text AS current_id
              FROM thread_post_calls k
              JOIN thread_posts p ON p.post_id = k.post_id
              JOIN conversation_threads t ON t.conversation_thread_id = k.thread_id
              JOIN workspaces w ON w.workspace_id = t.workspace_id
              LEFT JOIN users u ON u.user_id = p.user_id
              LEFT JOIN conversation_threads conv
                     ON {chat_conversation_of("k.bot_id", "k.thread_id", "conv")}
             WHERE k.bot_id = %(bot)s AND w.workspace_id = ANY(%(workspaces)s::uuid[])
               AND w.status <> 'deleted' AND p.author_kind = 'member'
               AND (%(before)s::bigint IS NULL OR p.post_seq < %(before)s)
             ORDER BY p.post_seq DESC
             LIMIT %(limit)s
            """,
            {
                "bot": bot_id, "workspaces": sorted(workspace_ids),
                "before": before, "limit": limit,
            },
        )
        calls = [dict(r) for r in await cur.fetchall()]
        if not calls:
            return []
        work = await _work(cur, bot_id, calls)
        answers = await _answers(cur, bot_id, {p: w["opened_by"] for p, w in work.items()})
    return [_settled(c, work[c["post_id"]], answers.get(c["post_id"], [])) for c in calls]


async def _work(cur, bot_id: str, calls: Sequence[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """What became of each call: the run that took it, the call that run
    answers (``opened_by``) and whether its fallback answer is still to post;
    for one no run took, whether its job still waits, one that died and will
    be made due again (``outbox_alerts.revive_dead_alerts``) included."""
    await cur.execute(
        f"""
        SELECT c.post_id::text AS post_id,
               (c.run_id IS NULL AND EXISTS (
                   SELECT 1 FROM hook_outbox o
                    WHERE o.idempotency_key IN (c.key, c.key || ':again')
                      AND (o.status IN ('pending', 'claimed')
                           OR (o.status = 'dead' AND {revivable_sql()})))) AS waits,
               r.status AS run_status, r.conversation_thread_id::text AS ran_in,
               {resume_due_sql("r")} AS resumes,
               r.metadata->'{MENTION_RUN_META}'->>'post_id' AS opened_by,
               -- A run that paused is taken up by a later one of the thread.
               EXISTS (
                   SELECT 1 FROM conversation_responses e
                    WHERE e.conversation_thread_id = r.conversation_thread_id
                      AND e.run_seq > r.run_seq
                      AND e.status NOT IN ('in_progress', 'interrupted')) AS ended_since,
               EXISTS (
                   SELECT 1 FROM hook_outbox f
                    WHERE f.idempotency_key =
                              r.conversation_response_id::text || ':{MENTION_FALLBACK_HOOK}'
                      AND f.status IN ('pending', 'claimed')) AS answer_due
          FROM unnest(%(posts)s::uuid[], %(runs)s::uuid[], %(keys)s::text[])
                   AS c (post_id, run_id, key)
          LEFT JOIN conversation_responses r ON r.conversation_response_id = c.run_id
        """,
        {
            "posts": [c["post_id"] for c in calls],
            "runs": [c["run_id"] for c in calls],
            "keys": [mention_key(c["post_id"], bot_id) for c in calls],
            **REVIVED_WITHIN,
        },
    )
    return {r["post_id"]: dict(r) for r in await cur.fetchall()}


async def _answers(
    cur, bot_id: str, opened_by: Mapping[str, Optional[str]]
) -> dict[str, list[dict[str, Any]]]:
    """The bot's posts in each call's own chat that answer it, oldest first:
    those written for it (``answers_post_id``), and for a call a turn opened
    by another took in (``opened_by``, by call), what that turn posted after
    it where it is answered. A post in another chat is left out: the viewer
    may not reach that one."""
    await cur.execute(
        f"""
        SELECT c.post_id::text AS call_id, a.post_id::text AS post_id, a.number, a.created_at,
               a.text, {_files("a")} AS files
          FROM unnest(%(posts)s::uuid[], %(openers)s::uuid[]) AS w (call_id, opened_by)
          JOIN thread_posts c ON c.post_id = w.call_id
          JOIN thread_posts a
            ON a.thread_id = c.thread_id AND a.bot_id = %(bot)s AND a.author_kind = 'bot'
           AND a.post_seq > c.post_seq
         WHERE a.answers_post_id = c.post_id
            OR (a.answers_post_id = w.opened_by AND {in_place_sql("a", "c")})
         ORDER BY a.post_seq
        """,
        {"bot": bot_id, "posts": list(opened_by), "openers": list(opened_by.values())},
    )
    found: dict[str, list[dict[str, Any]]] = {}
    for row in await cur.fetchall():
        row = dict(row)
        found.setdefault(row.pop("call_id"), []).append(row)
    return found


def _settled(
    call: dict[str, Any], work: dict[str, Any], answers: list[dict[str, Any]]
) -> dict[str, Any]:
    current = call["current_id"]
    return {
        **call, "answers": answers, "status": _status(call, work, bool(answers)),
        "conversation_id": current if current and work["ran_in"] == current else None,
    }


def _status(call: dict[str, Any], work: dict[str, Any], answered: bool) -> CallStatus:
    """Why it failed stays out: a refusal is its caller's alone to read."""
    if call["refused"]:
        return "failed"
    ran = work["run_status"]
    if ran == "in_progress" or work["resumes"] or (work["answer_due"] and not answered):
        return "running"
    if ran == "interrupted" and not work["ended_since"]:
        return "running"
    if work["waits"]:
        return "queued"
    if answered:
        return "answered"
    return "failed" if call["run_id"] else "dropped"
