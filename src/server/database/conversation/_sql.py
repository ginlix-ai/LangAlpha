"""Shared SQL fragments for the conversation thread and response queries."""


def sql_literals(statuses: tuple) -> str:
    """Render a status vocabulary as a SQL IN-list.

    The tuples come from ``contracts.status`` — every status IN-filter in this
    package must build from those constants through here, never a hand-typed
    list, so the SQL cannot drift from the Python classification. Nothing
    user-supplied reaches this, and binding as parameters would cost the
    planner the constant folding that keeps the branch filters index-friendly.
    """
    return ", ".join(f"'{s}'" for s in statuses)

# The thread row that every thread response model is built from. A query
# appends what only it serves (the seen cursor, the share fields), so a new
# column added here reaches every reader and writer that returns a whole
# thread. Writes that answer only their own fields (the title CAS, the share
# update) project those alone.
_THREAD_COLUMN_NAMES = (
    "conversation_thread_id", "workspace_id", "current_status", "msg_type",
    "thread_index", "title", "platform", "metadata", "is_shared", "is_pinned",
    "archived_at", "llm_model", "subagents_allowed", "reasoning_effort",
    "fast_mode", "bot_id", "bot_role", "group_chat", "created_at", "updated_at",
)
_THREAD_COLUMNS = ", ".join(_THREAD_COLUMN_NAMES)
# For a query that joins another table under the ``t`` alias.
_THREAD_COLUMNS_T = ", ".join(f"t.{c}" for c in _THREAD_COLUMN_NAMES)


#: ``conversation_threads.bot_role`` (migration 172): a bot's own
#: conversation, or a thread a bot handed work to.
BOT_CONVERSATION = "conversation"
BOT_WORK = "work"


def bot_conversation(alias: str = "t") -> str:
    """Whether thread ``alias`` is a bot's own conversation: a person's
    bot's one, or a workspace bot's: a private chat with one person, or a
    chat conversation, where one group chat's calls run (migration 190)."""
    return f"{alias}.bot_role = '{BOT_CONVERSATION}'"


def conversation_of(bot_id_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is the one conversation of the person's bot
    ``bot_id_sql`` names. A workspace bot has none that is the bot's alone
    (:func:`member_chat_of`, :func:`chat_conversation_of`), so this finds
    nothing for one. Spelled as ``uq_threads_bot_calls``' predicate, so that
    index serves it."""
    return (
        f"{alias}.bot_id = {bot_id_sql} AND {bot_conversation(alias)}"
        f" AND {alias}.bot_member_id IS NULL AND {alias}.bot_chat_id IS NULL"
    )


def chat_conversation_of(bot_id_sql: str, chat_id_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is the conversation where the workspace bot
    ``bot_id_sql`` answers the group chat ``chat_id_sql``: one thread at
    most. Spelled as ``uq_threads_bot_chat``'s predicate, so that index
    serves it."""
    return (
        f"{alias}.bot_id = {bot_id_sql} AND {bot_conversation(alias)}"
        f" AND {alias}.bot_chat_id = {chat_id_sql}"
    )


def calls_conversation_of(bot_id_sql: str, chat_id_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is where the bot ``bot_id_sql`` answers the
    group chat ``chat_id_sql``: a person's bot's one conversation, or a
    workspace bot's for that chat. A bot has one kind or the other, so one
    thread at most."""
    return (
        f"{alias}.bot_id = {bot_id_sql} AND {bot_conversation(alias)}"
        f" AND {alias}.bot_member_id IS NULL"
        f" AND ({alias}.bot_chat_id IS NULL OR {alias}.bot_chat_id = {chat_id_sql})"
    )


def for_group_chat(alias: str = "t") -> str:
    """Whether thread ``alias`` is a workspace bot's conversation for one
    group chat, whichever: only that chat's calls run there, so nothing a
    person sends may go to one (``contracts.group_chat.is_chat_conversation``
    in Python)."""
    return f"({bot_conversation(alias)} AND {alias}.bot_chat_id IS NOT NULL)"


def member_chat_of(bot_id_sql: str, member_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is the private chat of the workspace bot
    ``bot_id_sql`` with the person ``member_sql``: one thread at most.
    Spelled as ``uq_threads_bot_member_chat``'s predicate, so that index
    serves it."""
    return (
        f"{alias}.bot_id = {bot_id_sql} AND {bot_conversation(alias)}"
        f" AND {alias}.bot_member_id = {member_sql}"
    )


def outside_conversation(alias: str = "t") -> str:
    """Whether thread ``alias`` is where a workspace bot answers another
    workspace's group chat: never shared with the bot's workspace, so the
    ordinary rule opens it to nobody (``access.thread_access``)."""
    return f"({for_group_chat(alias)} AND {alias}.workspace_shared_at IS NULL)"


def any_conversation_of(bot_id_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is any conversation of the bot, for a write
    that applies to them all (its name, its model)."""
    return f"{alias}.bot_id = {bot_id_sql} AND {bot_conversation(alias)}"


def group_chat(alias: str = "t") -> str:
    """Whether thread ``alias`` is a shared workspace's group chat
    (migration 179), where only members and their bots write: the one SQL
    spelling, as ``contracts.group_chat.is_group_chat`` is the one in Python.
    Spelled as ``idx_threads_group_chats``' predicate, so that index serves
    it."""
    return f"{alias}.group_chat"


def listed(alias: str = "t") -> str:
    """Whether thread ``alias`` belongs in a thread list: a bot's own
    conversation is reached through its bot, a group chat through its
    workspace's list of them and a side chat through its parent, so no other
    list shows any of them."""
    return (
        f"({bot_conversation(alias)}) IS NOT TRUE AND NOT {group_chat(alias)}"
        f" AND {not_side_chat(alias)}"
    )


def not_bot_work_of(user_sql: str, alias: str = "t") -> str:
    """Whether thread ``alias`` is anything but work a bot of the user
    ``user_sql`` names handed off, for a list that shows those threads under
    their bot. ``IS NOT TRUE`` keeps a thread with no role, where
    ``NOT (...)`` would drop it. Deleting a bot clears its threads' marks, so
    they rejoin the list on their own."""
    return (
        f"({alias}.bot_role = '{BOT_WORK}' AND {alias}.bot_id IN"
        f" (SELECT b.bot_id FROM bots b WHERE b.user_id = {user_sql})) IS NOT TRUE"
    )


def current_handle_join(alias: str = "h", thread: str = "t") -> str:
    """The join a list query reads each thread's current handle through:
    select ``<alias>.handle``, and join it after the page is cut, beside the
    lifecycle laterals. ``uq_thread_handles_current`` makes it one row at
    most, so it never widens the rows."""
    return (
        f"LEFT JOIN thread_handles {alias}"
        f" ON {alias}.thread_id = {thread}.conversation_thread_id AND {alias}.is_current"
    )


CURRENT_HANDLE_JOIN = current_handle_join()


def current_handle(thread: str) -> str:
    """The current handle of the one thread ``thread`` names (an alias, or
    the table), as a scalar: for a single-row read, where a join would be
    the only one in the query."""
    return (
        "(SELECT th.handle FROM thread_handles th"
        f" WHERE th.thread_id = {thread}.conversation_thread_id AND th.is_current)"
    )


def workspace_bot_conversation(alias: str = "t") -> str:
    """Whether thread ``alias`` is a workspace bot's conversation: one with
    a person or one for a group chat. A person's bot's is neither."""
    return (
        f"({bot_conversation(alias)} AND ({alias}.bot_member_id IS NOT NULL"
        f" OR {alias}.bot_chat_id IS NOT NULL))"
    )


def shareable_thread(alias: str = "t") -> str:
    """Whether thread ``alias`` may open beyond its workspace. Listed forks
    still carry private context copied from a side chat, and a workspace
    bot's conversation is for the people its workspace reaches alone."""
    return (
        f"({alias}.metadata->'fork'->>'kind') IS DISTINCT FROM 'side_chat' AND "
        f"({alias}.metadata->'fork'->>'private_context') IS DISTINCT FROM 'true' AND "
        f"({workspace_bot_conversation(alias)}) IS NOT TRUE"
    )


def not_side_chat(alias: str = "t") -> str:
    """A side chat belongs in its parent's panel until detached."""
    fork = f"{alias}.metadata->'fork'"
    # A first send can race the parent's deletion. Preserve its fork, but
    # only show it once the question actually exists.
    return f"""(({fork}->>'kind') IS DISTINCT FROM 'side_chat' OR
        ({fork}->>'detached' = 'true' AND EXISTS (
            SELECT 1 FROM conversation_queries side_query
            WHERE side_query.conversation_thread_id = {alias}.conversation_thread_id
        )))"""


def message_words(alias: str = "q") -> str:
    """What the person wrote in the message of query row ``alias``, as a list
    or a title shows it. One sent with comments is stored as the block written
    for the agent, so its words are the note and each comment's, from the
    ``ShownSend`` beside it, which clips a long comment (``sent_words`` reads
    them whole)."""
    shown = f"{alias}.metadata->'artifact_comments'"
    return f"""CASE WHEN jsonb_typeof({shown}) = 'object' THEN concat_ws(E'\\n\\n',
            NULLIF(btrim({shown}->>'note', E' \\n\\t'), ''),
            (SELECT string_agg(c.words #>> '{{}}', E'\\n\\n' ORDER BY c.place)
             FROM jsonb_path_query({shown}, 'lax $.comments[*].text')
                  WITH ORDINALITY AS c(words, place)))
        ELSE {alias}.content END"""


def first_query(*, untitled_only: bool = False) -> str:
    """The first message of thread ``t``, which an untitled thread shows as
    its title: a query for one row of one column, ``content``.
    ``untitled_only`` reads nothing for a titled thread, for a lateral join,
    whose ``ON`` would read it for every thread first."""
    gate = "NULLIF(t.title, '') IS NULL AND " if untitled_only else ""
    return f"""
        SELECT left({message_words()}, 120) AS content FROM conversation_queries q
        WHERE {gate}q.conversation_thread_id = t.conversation_thread_id
        ORDER BY q.turn_index ASC LIMIT 1"""


# A thread's title, or for an untitled one its first message, as every
# listing shows it: a hand-off's thread runs before its title is written. For
# a query that joins the thread under the ``t`` alias.
TITLE_OR_FIRST_QUERY = f"COALESCE(NULLIF(t.title, ''), ({first_query()}))"


def owner_subagents_default(workspace_id_sql: str) -> str:
    """The subagents default of a workspace's owner, as a SQL boolean.

    ``other_preference.subagents_default``, where only a stored JSON ``false``
    turns it off: no preferences row, no key, or a value no writer should have
    stored all compare distinct from it, so a bad preference never fails a
    statement. Kept out of ``agent_preference``, which the agent can write.
    """
    return f"""((
        SELECT p.other_preference -> 'subagents_default'
        FROM workspaces w
        JOIN user_preferences p ON p.user_id = w.user_id
        WHERE w.workspace_id = {workspace_id_sql}
    ) IS DISTINCT FROM 'false'::jsonb)"""


def stored_subagents_allowed(value_sql: str, workspace_id_sql: str) -> str:
    """The subagent switch a write stores: NULL when it equals the default.

    A thread set to the side its owner's default is on follows the default,
    so it moves when the default does. Decided in the statement, against the
    default as committed, never by a client: one tab's copy of the default can
    be behind a change made in another.
    """
    return f"NULLIF({value_sql}::boolean, {owner_subagents_default(workspace_id_sql)})"


# ``usage_settled_at`` rides along because it is the settle instant itself, and
# replay pairs it with the query timestamp to say how long a turn took. Readers
# that go through ``_SETTLED_ATTEMPTS`` directly get it from the ``*``; one that
# projects these lists would otherwise be left with the start-plus-duration
# estimate, which measures from before the row existed.
#
# Replay reads every settled row of a thread on each open, but needs a row's
# ``replay_facts`` only for a turn it projects afresh or stubs. Those re-read
# their rows by id (``get_replay_responses``), so a cached open never moves the
# facts of its whole history over the wire, the legacy facts of an older turn
# among them. A row read without ``replay_facts`` has them still to read.
_LIGHT_RESPONSE_COLUMNS = (
    "conversation_response_id, conversation_thread_id, turn_index, status, "
    "interrupt_reason, metadata, warnings, errors, execution_time, created_at, "
    "usage_settled_at, attempt_no, retry_of_run_id"
)

# 1.6: retries append attempt rows at the SAME turn_index, and the live run is
# an in_progress row. History readers must see ONE row per turn — the newest
# attempt that has settled. in_progress is the slot, not history (pre-v4 no
# row existed until finalize, so excluding it preserves reader semantics).
# DISTINCT ON (turn_index) + attempt_no DESC picks that row without leaking a
# rank column into SELECT-* consumers.
#
# ``xmin`` rides along for the replay projection cache, which fingerprints a
# turn's table-sourced inputs: every one of them lives on this row, and any
# UPDATE (the finalize among them) writes a new tuple version. It is a
# tuple-header read, so it costs nothing — and a subquery cannot expose it,
# which is why it belongs here rather than at the replay call site.
def settled_attempts(columns: str, thread: str = "%s") -> str:
    """The query for the row each turn of a thread reads. ``thread`` is what
    the thread id is matched against: a bound parameter, or an outer column
    such as ``t.conversation_thread_id`` when this is a lateral join, so a
    job counting turns across threads selects the rows replay reads."""
    return f"""
    SELECT DISTINCT ON (turn_index) {columns}, xmin
    FROM conversation_responses
    WHERE conversation_thread_id = {thread} AND status <> 'in_progress'
    ORDER BY turn_index ASC, attempt_no DESC
"""


_SETTLED_ATTEMPTS = settled_attempts("*")
