"""Whose rows a search reads, and everything said in them.

Ownership is never stored: a reader joins the thread's workspace for its
user, and leaves out deleted workspaces. Every read of the palette's (threads,
what was said, files, a preview, the words a correction draws on) takes the
same ``Scope``, so none finds or tells of what another would leave out.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from src.server.database.conversation import _sql
from src.server.database.conversation.thread_reach import visible_sql
from src.server.database.search.sql import between


@dataclass(frozen=True)
class Scope:
    """A search as it was asked, but for its words."""

    user_id: str
    #: Inside this workspace, or this thread.
    workspace_id: str | None = None
    thread_id: str | None = None
    #: The shared workspaces the user reaches now, whose rows are their
    #: holders'.
    shared: Sequence[str] = ()
    #: Whether group chats are on, and read by whoever reaches their shared
    #: workspace.
    posts: bool = False
    #: Whether what subagents reported is read, beside the conversations.
    tasks: bool = True
    #: The threads whose turns ``thread_id``, a fork, shows before its own,
    #: each with the last turn it shows of it and the newest run it saw there.
    borrowed: Sequence[tuple[str, int, int]] = ()
    #: Whether ``thread_id`` is a workspace bot's conversation for another
    #: workspace's group chat that ``thread_access`` has let the user into:
    #: the thread rule opens it to nobody.
    outside: bool = False
    #: In ``[since, until)``: threads updated, words said, files changed.
    since: datetime | None = None
    until: datetime | None = None
    #: The files the panel leaves out, for ``LISTED_FILE``.
    excluded: Sequence[str] = ()
    root_excluded: str = ""


# The paths the file panel lists: ``excluded`` are LIKE patterns over
# ``'/' || file_path``, ``root_excluded`` one over a root-level path.
LISTED_FILE = """NOT (('/' || f.file_path) LIKE ANY (%(excluded)s::text[]))
              AND NOT (f.file_path LIKE %(root_excluded)s
                       AND strpos(f.file_path, '/') = 0)"""


def reached_sql(params: dict[str, Any], scope: Scope) -> str:
    """The user's live workspaces ``w``, or the one the scope names."""
    params["user_id"] = scope.user_id
    mine = "w.user_id = %(user_id)s"
    if scope.shared:
        params["shared"] = list(scope.shared)
        mine = f"({mine} OR w.workspace_id = ANY(%(shared)s::uuid[]))"
    sql = f"{mine} AND w.status <> 'deleted'"
    if scope.workspace_id is not None:
        params["workspace_id"] = scope.workspace_id
        sql += " AND w.workspace_id = %(workspace_id)s::uuid"
    return sql


def _visible(scope: Scope, alias: str = "t") -> str:
    """The thread rule every list applies: another's thread in a shared
    workspace is one shared with it. Nothing to ask without one."""
    if not scope.shared:
        return "TRUE"
    return visible_sql(alias, "w.user_id", "%(user_id)s")


def listed_sql(scope: Scope) -> str:
    """The threads found by title: a group chat is found in its workspace's
    list of them, a side chat under its parent, and a workspace bot's work
    for a group chat from the message that called it."""
    return (
        f"NOT {_sql.group_chat('t')} AND {_sql.not_side_chat()} AND t.bot_chat_id IS NULL"
        f" AND {_visible(scope)}"
    )


# A side chat still under its parent, by the parent's id; NULL for any other
# thread, whose cast is then never tried.
_PARENT = """CASE WHEN t.metadata->'fork'->>'kind' = 'side_chat'
         AND (t.metadata->'fork'->>'detached') IS DISTINCT FROM 'true'
    THEN (t.metadata->'fork'->>'thread_id')::uuid END"""

# The thread a fork that copied its source's turns (made before forks showed
# them from the source) took them from; NULL for any other thread. A fork that
# borrows holds no rows for the turns it shows.
_COPIED_FROM = """CASE WHEN (t.metadata->'fork'->>'kind') IS DISTINCT FROM 'side_chat'
         AND (t.metadata->'fork'->'borrow'->>'turn_base') IS NULL
    THEN (t.metadata->'fork'->>'thread_id')::uuid END"""


def said_in_sql(params: dict[str, Any], scope: Scope) -> str:
    """The query for the threads whose words the user may search, one row
    each: ``live``; ``opens_in``, the thread that opens it (its parent, for a
    side chat); ``side_chat``; ``group_chat``; ``in_shared``, whether others
    may write in it; ``copied_from``; and ``held_in``, the thread its rows are
    under, its own.

    A fork has a further row for each thread it borrows turns from, with that
    thread as ``held_in``, the last turn it shows as ``shown_through`` and the
    newest run it saw there as ``seen_run`` (both NULL on every other row), so
    its borrowed turns are found as its own.

    A side chat is its author's alone, while its parent is still there for
    them to open it under, as the parent's own list of them has it. A group
    chat is read by whoever reaches its shared workspace
    (``thread_posts.service.reach_chat``). A workspace bot's conversation for
    a group chat is searched only inside itself: what it answered is found in
    the chat."""
    owned = reached_sql(params, scope)
    if scope.thread_id is not None:
        params["thread_id"] = scope.thread_id
        owned += " AND t.conversation_thread_id = %(thread_id)s::uuid"
    side_chat = f"""parent.conversation_thread_id IS NOT NULL
        AND (t.metadata->'fork'->>'closed') IS DISTINCT FROM 'true'
        AND t.metadata->'fork'->>'by' = %(user_id)s AND {_visible(scope, "parent")}"""
    visible = _visible(scope)
    if scope.thread_id is None:
        visible += " AND t.bot_chat_id IS NULL"
    elif scope.outside:
        visible = f"({visible} OR {_sql.outside_conversation('t')})"
    kinds = f"""(NOT {_sql.group_chat('t')} AND {visible}
        AND ({_sql.not_side_chat()} OR ({side_chat})))"""
    if scope.posts and scope.shared:
        kinds += (
            f" OR ({_sql.group_chat('t')} AND w.workspace_id = ANY(%(shared)s::uuid[]))"
        )
    in_shared = "w.workspace_id = ANY(%(shared)s::uuid[])" if scope.shared else "FALSE"
    threads = f"""
        SELECT t.conversation_thread_id,
               t.archived_at IS NULL AND parent.archived_at IS NULL AS live,
               COALESCE(parent.conversation_thread_id, t.conversation_thread_id) AS opens_in,
               parent.conversation_thread_id IS NOT NULL AS side_chat,
               {_sql.group_chat('t')} AS group_chat, {in_shared} AS in_shared,
               {_COPIED_FROM} AS copied_from, t.conversation_thread_id AS held_in,
               NULL::int AS shown_through, NULL::bigint AS seen_run
        FROM conversation_threads t
        JOIN workspaces w ON w.workspace_id = t.workspace_id
        LEFT JOIN conversation_threads parent
          ON parent.conversation_thread_id = {_PARENT}
         AND parent.workspace_id = t.workspace_id
        WHERE {owned} AND ({kinds})"""
    if not scope.borrowed:
        return threads
    params["borrowed"], params["shown_through"], params["seen_run"] = (
        list(column) for column in zip(*scope.borrowed)
    )
    return f"""
        WITH fork AS ({threads})
        SELECT * FROM fork
        UNION ALL
        SELECT f.conversation_thread_id, f.live, f.opens_in, FALSE, FALSE, f.in_shared, NULL,
               b.held_in, b.through, b.seen_run
        FROM fork f
        CROSS JOIN unnest(%(borrowed)s::uuid[], %(shown_through)s::int[], %(seen_run)s::bigint[])
            AS b(held_in, through, seen_run)"""


# Whether the thread ``o`` of ``owned`` shows the turn ``s`` it is joined to.
# What a fork shows was read before this search: a turn answered again since
# is held to the run here, in the statement that reads it.
SHOWN_TURN = """(o.shown_through IS NULL OR (s.turn_index <= o.shown_through AND EXISTS (
    SELECT 1 FROM conversation_responses seen
    WHERE seen.conversation_response_id = s.conversation_response_id
      AND seen.run_seq <= o.seen_run)))"""

# Whether the post ``p`` is the user's own words: a bot's post is written as
# its owner.
MY_POST = "(p.author_kind = 'member' AND p.user_id = %(user_id)s)"

# The name the group chat gives the writer ``p`` of a post, their account ``u``.
POST_AUTHOR = "CASE WHEN p.author_kind = 'bot' THEN p.bot_name ELSE u.name END"


# The messages ``sent`` people sent while the turn ``s`` was running, a row each.
SENT_DURING = """jsonb_to_recordset(s.sent_during)
    AS sent(id text, text text, user_id text, at timestamptz)"""

# Who sent the turn whose response is ``r``, or the message ``sent`` while it ran.
SENDER = "CASE WHEN sent.id IS NULL THEN r.user_id ELSE sent.user_id END"


def sent_by_another(in_shared: str) -> str:
    """Whether :data:`SENDER` is someone other than the user, ``in_shared``
    being the thread's (:func:`said_in_sql`). A message naming no sender is
    taken for the user's, as its replay shows it."""
    return f"COALESCE({in_shared} AND {SENDER} <> %(user_id)s, FALSE)"


def said_sql(params: dict[str, Any], scope: Scope) -> str:
    """Everything said in the threads of ``owned`` (:func:`said_in_sql`), a
    row a turn, a message sent while one ran (``item`` its id), a task's report
    or a post, each with the text of its two sides.

    A turn or a report a copied fork holds is left out while its source,
    searched beside it, says the same."""

    def copied(table: str, same: str) -> str:
        return f"""NOT (o.copied_from IS NOT NULL AND EXISTS (
            SELECT 1 FROM owned source JOIN {table} x
              ON x.conversation_thread_id = source.conversation_thread_id
            WHERE source.conversation_thread_id = o.copied_from AND {same}))"""

    def dated(column: str) -> str:
        return between(column, scope.since, scope.until, params)

    sent_at = "COALESCE(sent.at, s.turn_at)"
    # A turn and what was sent while it ran come from one read of its row. An
    # arm of their own for the few that hold such messages had no index to find
    # them by, and the planner looked for them in every user's turns.
    sources = [f"""
        SELECT o.*, s.turn_index, said.at, 'turn' AS source, said.item,
               said.user_text, said.answer_text
        FROM owned o
        JOIN thread_search_turns s ON s.conversation_thread_id = o.held_in AND {SHOWN_TURN}
        CROSS JOIN LATERAL (
            SELECT s.turn_at AS at, '' AS item, s.user_text, s.answer_text
            WHERE {copied("thread_search_turns", """x.turn_index = s.turn_index
                AND x.user_text = s.user_text AND x.answer_text = s.answer_text""")}
              {dated("s.turn_at")}
            UNION ALL
            SELECT {sent_at}, sent.id, sent.text, ''
            FROM {SENT_DURING}
            WHERE s.sent_during <> '[]'
              AND {copied("thread_search_turns", "x.turn_index = s.turn_index AND x.sent_during = s.sent_during")}
              {dated(sent_at)}
        ) said"""]
    if scope.tasks:
        # A borrowed turn's tasks are left out: which of them the fork
        # carried, and so could open, is in its own ledger, not the source's.
        sources.append(f"""
        SELECT o.*, k.turn_index, k.reported_at, 'task', k.task_id, '', k.report
        FROM owned o
        JOIN thread_search_tasks k ON k.conversation_thread_id = o.held_in
        WHERE o.shown_through IS NULL
          AND {copied("thread_search_tasks", "x.task_id = k.task_id AND x.report = k.report")}
          {dated("k.reported_at")}""")
    if scope.posts and scope.shared:
        sources.append(f"""
        SELECT o.*, 0, p.created_at, 'post', p.post_id::text,
               CASE WHEN {MY_POST} THEN p.text ELSE '' END,
               CASE WHEN {MY_POST} THEN '' ELSE p.text END
        FROM owned o
        JOIN thread_posts p ON p.thread_id = o.held_in
        WHERE o.group_chat {dated("p.created_at")}""")
    return " UNION ALL ".join(sources)
