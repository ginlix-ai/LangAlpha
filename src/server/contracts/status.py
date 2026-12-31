"""Public status vocabulary (v4 1.6) — the one set the API speaks.

Internal stores keep narrower vocabularies: run rows use
``in_progress/completed/interrupted/error/cancelled``, tracker blobs use
``active/completed/interrupted/cancelled/failed/unknown``, and the thread
projection is a legacy free-form string. This module is the boundary — every
status crossing to a client maps through :func:`to_public`, so internal
renames never leak and the frontend switches on exactly one vocabulary.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from harness.agent.wire import INTERRUPT_REASON_CREDIT_PAUSE

# The public vocabulary is a PARTITION, not a list: every status is live
# (still owed to the user), terminal (settled), or one of the two singletons —
# `interrupted` (awaits input) and `idle` (the no-run placeholder).
# PUBLIC_STATUSES derives from the families below, so adding a status forces
# choosing its family. The frontend mirrors these two sets by hand in
# web/src/lib/threadLifecycle/store.ts (LIVE_STATUSES / TERMINAL_FAMILY) —
# change here first, then the mirror.
LIVE_PUBLIC_STATUSES = ("queued", "running", "stopping", "recovering")
TERMINAL_PUBLIC_STATUSES = ("completed", "failed", "cancelled")

PUBLIC_STATUSES = frozenset(
    {"idle", "interrupted", *LIVE_PUBLIC_STATUSES, *TERMINAL_PUBLIC_STATUSES}
)

# The one internal terminal set — both run ledgers (runs/lifecycle,
# subagent_runs) import it, and the migration CHECK constraints are
# test-bound to it, so a new outcome cannot land in one store only.
TERMINAL_STATUSES = ("completed", "interrupted", "error", "cancelled")

# Run-row spellings, for SQL that must classify without calling `to_public`.
# ⚠️ Run rows persist `error`; `failed` exists only downstream of `to_public`
# (migration CHECK, 001_initial_schema.py:341), so a NOT-IN filter over the
# public vocabulary would leave every errored run classified live forever.
# `interrupted` is live-LIKE here — it awaits the user, so the feed's live
# branch owns it and the terminal branch must not.
RAW_LIVE_STATUSES = ("in_progress", "interrupted")
RAW_TERMINAL_SNAPSHOT_STATUSES = ("completed", "error", "cancelled")

# Live-run internal spellings, refined by durable intent/liveness below.
_LIVE = ("in_progress", "active")

_LEGACY = {
    "error": "failed",  # run-row / thread-projection spelling
    "unknown": "idle",  # tracker's "no blob" placeholder
}


def to_public(
    raw: Any,
    *,
    cancel_requested_at: Any = None,
    has_executor: Optional[bool] = None,
) -> str:
    """Map any internal status to the public vocabulary.

    A live run refines by durable state: cancel intent → ``stopping``; known
    absence of a local executor (``has_executor=False``, tri-state — None
    means unknown) → ``recovering``. Unrecognized/absent values collapse to
    ``idle`` rather than leaking an internal spelling.
    """
    value = getattr(raw, "value", raw)
    if value is None:
        return "idle"
    value = str(value)
    if value in _LIVE:
        if cancel_requested_at is not None:
            return "stopping"
        if has_executor is False:
            return "recovering"
        return "running"
    mapped = _LEGACY.get(value, value)
    return mapped if mapped in PUBLIC_STATUSES else "idle"


def is_terminal(raw: Any) -> bool:
    """True iff the internal status is a settled run outcome."""
    value = getattr(raw, "value", raw)
    return value is not None and str(value) in TERMINAL_STATUSES


def is_live(raw: Any) -> bool:
    """True iff the internal status names a run still in flight."""
    value = getattr(raw, "value", raw)
    return value is not None and str(value) in _LIVE


# The cancel stamp of a stop the account's suspension asked for. It is the
# account's ending, not the user's choice: a run carrying it is no user stop
# (``is_user_stop``), and every reader that derives an outcome reads it as the
# suspension.
SUSPENSION_STOP_META = "stopped_by_suspension"
#: The cancel stamp of a stop by a member of a shared workspace other than the
#: turn's sender. Still a person's stop; only the sender's queued messages are
#: settled as at an agent's stop, kept for the sender rather than handed to the
#: member who stopped it.
MEMBER_STOP_META = "stopped_by_member"
#: ``run_end``'s ``stopped_by`` for such a run, and its replay's.
SUSPENSION_STOPPER = "suspension"

#: Who asked for a stop: the user (their own turn), an agent (the Chief of
#: Staff, a hosted Claude Code session, a removal from a shared workspace,
#: which no person asked for), the account's suspension, or another member of
#: a shared workspace than the turn's sender.
Stopper = Literal["user", "agent", "suspension", "member"]
_STOP_MARKS: dict[str, Optional[str]] = {
    "user": None,
    "agent": "stopped_by_agent",
    "suspension": SUSPENSION_STOP_META,
    "member": MEMBER_STOP_META,
}


def stops_mark(stopper: Stopper) -> Optional[str]:
    """The metadata key the cancel stamp sets on the run; none for the
    user's own stop."""
    return _STOP_MARKS[stopper]


def gives_back(stopper: Stopper) -> bool:
    """Whether the stop hands the user's queued steers back to its caller:
    only the user's own does. Any other leaves them for the run's ending to
    keep for its sender."""
    return stopper == "user"


def chases_hand_offs(stopper: Stopper) -> bool:
    """Whether a stop that finds the run already ended also stops the turn a
    hand-off steered into it went on to: an agent's or a suspension's, which
    stop the work rather than one turn of it."""
    return stopper in ("agent", "suspension")


def stopper_of(row: Optional[Mapping[str, Any]]) -> Optional[Stopper]:
    """Who asked for a cancelled run's stop, read off its cancel stamp. None
    for any other ending, and for a cancel no one asked for: shutdown and
    recovery cancel runs too. The finalize sets ``cancelled_by_user`` on
    every stamped stop but a suspension's, whichever worker took it, so
    readers check the stamp and never ``cancel_requested_at``, which a
    system cancel sets as well."""
    if not row or row.get("status") != "cancelled":
        return None
    metadata = row.get("metadata")
    if not isinstance(metadata, dict):
        return None
    for stopper in ("suspension", "member", "agent"):
        if metadata.get(_STOP_MARKS[stopper]):
            return stopper
    return "user" if metadata.get("cancelled_by_user") else None


def asked_for(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff someone asked for the run's stop."""
    return stopper_of(row) is not None


def is_user_stop(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff a person, or an agent for them, stopped the run: any stop
    asked for but the account's suspension's, which is its ending rather
    than anyone's choice."""
    return stopper_of(row) not in (None, "suspension")


def is_suspension_stop(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff a run row was cancelled by its account's suspension."""
    return stopper_of(row) == "suspension"


# Endings whose subagents are collected and billed. A stop someone asked for
# (the user's, an agent's, a suspension's) bills them too, killed, for the
# work they did before it, and so does a stop the turn is resumed from, whose
# work is kept (``is_restart_interrupted``). Any other ending (an error, a
# timeout) is not the account's doing, so its subagents are killed unbilled.
COLLECTED_ENDINGS = frozenset({"completed", "interrupted"})


def bills_subagents(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff a settled run row's ending bills the subagents it spawned."""
    return bool(row) and (
        row.get("status") in COLLECTED_ENDINGS
        or asked_for(row)
        or is_restart_interrupted(row)
    )


# A graceful restart stops each running turn and each running subagent run so
# the next process can resume them: the turn's row carries this metadata key,
# the subagent run's failure the agent's ``RESTART_STOP_ERROR_TYPE``
# (``harness/agent/wire.py``). The resume reads both from the ledger, so
# neither may follow a name in code.
RESTART_INTERRUPTED_META = "interrupted_by_restart"
# What came of the main agent's stop of a task, the reply it is given.
TaskStopOutcome = Literal[
    "stopped", "stopping", "already_stopped", "already_finished", "not_found"
]
# Beside the mark on a turn the system stopped for another reason than a
# restart, to be resumed the same way: ``computer_lost`` for a turn that could
# not reach its computer, or whose computer stopped answering, which the
# resume words.
RESTART_REASON_META = "interrupted_by"
#: The reason, beside the mark, on a turn stopped because its computer did not
#: answer, and the ``stopped_by`` of its ``run_end`` and of its replay's close.
#: The turn's stop is no one's: a user's stop that lands first wins and keeps
#: its own.
COMPUTER_LOST_REASON = "computer_lost"
# How long after a restart its work is still resumed: a resume that late would
# surprise more than help.
RESTART_RESUME_TTL = timedelta(hours=1)
# How long a turn waits for its computer to come back and still runs by
# itself: a night with the machine closed, as a scheduled run waits.
COMPUTER_WAIT_TTL = timedelta(hours=24)
#: Run metadata of a turn that waits, or waited, for its computer: ``since``
#: (ISO time) when the first of its attempts found it away, ``tries`` how many
#: have, ``code`` the last failure's and ``computer_id`` the machine. Carried
#: from attempt to attempt, so the deadline is the message's, not the try's.
COMPUTER_WAIT_META = "computer_wait"
#: Run metadata of a turn that goes on from work its computer dropped under:
#: a second drop ends that work, for a machine that keeps dropping would
#: otherwise resume it without end.
RESUMED_LOST_META = "resumed_lost_computer"
#: Run metadata: how many seconds what the turn was asked had waited for a
#: computer before the run started, over every wait and queue it went through.
WAITED_META = "waited_s"
#: A steer's payload key, true once its thread waited for its computer while
#: the steer did: it may be read hours after it was written.
WAITED_STEER_KEY = "waited_for_computer"
#: Run metadata of a message that waited for its computer and will not be
#: sent by itself any more: the wait ran out, or its resume was refused.
NOT_SENT_META = "not_sent"
#: The ``stopped_by`` of such a run, which its sender may send again.
NOT_SENT_STOPPER = "not_sent"
#: Run metadata of an attempt that ended before the graph took its input
#: (``services.runs.pending_input``).
PENDING_INPUT_KEY = "pending_input"


def is_restart_interrupted(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff a run row was cancelled by a graceful restart and is owed a
    resume. A user's stop wins wherever it lands (the executor, or the
    finalize adopting a durable cancel), which drops the stamp."""
    if not row or row.get("status") != "cancelled":
        return False
    metadata = row.get("metadata")
    return isinstance(metadata, dict) and bool(metadata.get(RESTART_INTERRUPTED_META))


#: Run metadata key, true when a turn the server posted in the conversation
#: of a bot that answers in messages completed posting no message there and
#: taking in none of the person's: the chat draws nothing of it but what it
#: keeps whole, so it is news to nobody.
POSTED_NOTHING_META = "posted_nothing"


def drew_nothing(row: Optional[Mapping[str, Any]]) -> bool:
    """Whether the chat draws nothing of a settled run (``POSTED_NOTHING_META``
    on a completed row), so no reader takes its prose for its reply. Read off
    the row's status too, since a stop the finalize adopts keeps the stamp."""
    if not row or row.get("status") != "completed":
        return False
    metadata = row.get("metadata")
    return isinstance(metadata, Mapping) and metadata.get(POSTED_NOTHING_META) is True


def is_computer_lost_stop(row: Optional[Mapping[str, Any]]) -> bool:
    """True iff a run row was stopped because its computer did not
    answer, and by nothing anyone asked for. The reason stays on
    the row once a declined resume's settle takes the restart mark off."""
    metadata = (row or {}).get("metadata")
    return (
        bool(row)
        and row.get("status") == "cancelled"
        and isinstance(metadata, dict)
        and metadata.get(RESTART_REASON_META) == COMPUTER_LOST_REASON
        and stopper_of(row) is None
    )


def run_end_stopper(row: Optional[Mapping[str, Any]]) -> Optional[str]:
    """The ``stopped_by`` a cancelled run's ``run_end``, and its replay's close,
    name, so a reader tells the stop from the user's own: the account's
    suspension, or a lost computer, a message it left unsent told apart
    (``NOT_SENT_STOPPER``). None for anyone's other stop."""
    if is_suspension_stop(row):
        return SUSPENSION_STOPPER
    if not is_computer_lost_stop(row):
        return None
    assert row is not None
    return NOT_SENT_STOPPER if row["metadata"].get(NOT_SENT_META) else COMPUTER_LOST_REASON


def computer_wait_of(row: Optional[Mapping[str, Any]]) -> dict[str, Any]:
    """A run's record of waiting for its computer (``COMPUTER_WAIT_META``),
    empty for a run that never did."""
    metadata = (row or {}).get("metadata")
    wait = metadata.get(COMPUTER_WAIT_META) if isinstance(metadata, Mapping) else None
    return dict(wait) if isinstance(wait, Mapping) else {}


def _aware(stored: Any) -> Optional[datetime]:
    """A stored ISO time, None for anything else and for one with no zone."""
    try:
        parsed = datetime.fromisoformat(stored) if isinstance(stored, str) else None
    except ValueError:
        return None
    return parsed if parsed is not None and parsed.tzinfo is not None else None


def waited_for_computer(row: Optional[Mapping[str, Any]]) -> timedelta:
    """How long what ``row``'s turn was asked has waited for a computer by now:
    before the run started, and since its computer went away, for a run that
    ended there, whoever ended the wait. A run that tries a waiting message
    again keeps the wait's first ``since``, already counted up to its start."""
    metadata = (row or {}).get("metadata")
    if not isinstance(metadata, Mapping):
        return timedelta(0)
    waited = timedelta(seconds=float(metadata.get(WAITED_META) or 0))
    since = _aware(computer_wait_of(row).get("since"))
    if since is not None and metadata.get(RESTART_REASON_META) == COMPUTER_LOST_REASON:
        started = (row or {}).get("created_at")
        waited += datetime.now(timezone.utc) - (max(since, started) if started else since)
    return waited


def waiting_since(row: Mapping[str, Any]) -> Optional[datetime]:
    """When the stopped run ``row`` began to wait for its resume: when its
    computer was first found away, else its own stop. A turn that ran after a
    wait keeps that wait's record, so a restart's stop of it counts from the
    stop."""
    since = computer_wait_of(row).get("since") if is_computer_lost_stop(row) else None
    return _aware(since) or row.get("cancel_requested_at")


def resume_expires_at(row: Mapping[str, Any]) -> Optional[datetime]:
    """When the stopped run ``row`` is past resuming: a day for a lost
    computer, an hour for a restart. None before its stop is stamped."""
    since = waiting_since(row)
    if since is None:
        return None
    return since + (COMPUTER_WAIT_TTL if is_computer_lost_stop(row) else RESTART_RESUME_TTL)


def restart_resume_expired(row: Mapping[str, Any]) -> bool:
    """Whether the stopped run ``row`` is past resuming (``resume_expires_at``)."""
    expires = resume_expires_at(row)
    return expires is not None and datetime.now(timezone.utc) > expires


def computer_lost_sql(run: str) -> str:
    """Whether the run ``run`` was stopped for a computer that went away,
    waiting for it still or not."""
    return f"""({run}.status = 'cancelled'
        AND COALESCE({run}.metadata->>'{RESTART_REASON_META}', '')
            = '{COMPUTER_LOST_REASON}')"""


def waits_for_computer(row: Optional[Mapping[str, Any]]) -> bool:
    """:func:`waits_for_computer_sql` for the run ``row``."""
    metadata = (row or {}).get("metadata") or {}
    return (
        is_restart_interrupted(row)
        and is_computer_lost_stop(row)
        and (PENDING_INPUT_KEY in metadata or not metadata.get(RESUMED_LOST_META))
    )


def waits_for_computer_sql(run: str) -> str:
    """Whether the run ``run`` is stopped for a computer that went away and
    is to go on once it is back, expired or not. Work that dropped a second
    time is not (``RESUMED_LOST_META``)."""
    return f"""({computer_lost_sql(run)}
        AND COALESCE({run}.metadata->>'{RESTART_INTERRUPTED_META}', '') = 'true'
        AND NOT (COALESCE({run}.metadata->>'{RESUMED_LOST_META}', '') = 'true'
            AND NOT ({run}.metadata ? '{PENDING_INPUT_KEY}')))"""


def resume_open_sql(run: str) -> str:
    """:func:`restart_resume_expired` negated, for the run ``run`` in SQL. A
    percent-free expression, so any statement may hold it."""
    lost = f"{run}.metadata->>'{RESTART_REASON_META}' = '{COMPUTER_LOST_REASON}'"
    return f"""(CASE WHEN {lost} THEN COALESCE(
            ({run}.metadata->'{COMPUTER_WAIT_META}'->>'since')::timestamptz,
            {run}.cancel_requested_at)
            > NOW() - make_interval(secs => {COMPUTER_WAIT_TTL.total_seconds():.0f})
        ELSE {run}.cancel_requested_at
            > NOW() - make_interval(secs => {RESTART_RESUME_TTL.total_seconds():.0f}) END)"""


def waiting_run_sql(run: str, *, or_expired: bool = False) -> str:
    """Whether ``run`` waits for its computer and will still run by itself:
    the thread's latest run, stopped for one that went away, not yet past
    resuming, or with ``or_expired`` past it too."""
    return f"""({waits_for_computer_sql(run)}
        AND {"TRUE" if or_expired else resume_open_sql(run)}
        AND NOT EXISTS (
            SELECT 1 FROM conversation_responses newer
             WHERE newer.conversation_thread_id = {run}.conversation_thread_id
               AND newer.run_seq > {run}.run_seq))"""


# Every interrupt raised here names itself: the ones this codebase raises
# directly carry ``type``, and the tool-approval middleware carries
# ``name``/``args`` instead. Reading that discriminator IS the classification,
# so the only thing spelled out below is which of the three questions the user
# is being asked. Enumerating actions instead would rot on the next one added.
_QUESTION_TYPE = "ask_user_question"

# The ``interrupt_reason`` vocabulary, most specific first — one tuple serving
# as both the closed value set and the precedence order, so a new reason cannot
# be added without deciding what it outranks. ``credit_pause`` leads because it
# is the one value with behaviour attached (the resume query selects on it), so
# it must not lose to a proposal raised alongside it. ``_classify_one`` must
# only ever return a member; ``.index`` below is what enforces that.
INTERRUPT_REASONS = (
    INTERRUPT_REASON_CREDIT_PAUSE,
    "user_question",
    "approval_required",
)

# The pauses that wait on the person who sent the turn answering something.
INTERRUPT_REASONS_AWAITING_ANSWER = ("user_question", "approval_required")


def _action_requests(interrupts: Any):
    """Every action request across every payload.

    The approval middleware batches a turn's whole approval set into one
    ``interrupt()``, so a payload's requests are siblings, not a leader and a
    tail — reading only the first would let precedence depend on tool-call
    order within a payload while claiming to be order-independent.
    """
    for intr in interrupts:
        value = getattr(intr, "value", None)
        if isinstance(value, dict):
            yield from (
                r for r in value.get("action_requests", ()) if isinstance(r, dict)
            )


def _classify_one(request: dict) -> Optional[str]:
    kind = request.get("type")
    if kind == INTERRUPT_REASON_CREDIT_PAUSE:
        return INTERRUPT_REASON_CREDIT_PAUSE
    if kind == _QUESTION_TYPE:
        return "user_question"
    if kind:
        # A typed interrupt this function has not met. An interrupt always
        # waits on the user, and past a question or a top-up the only shape
        # left is "approve this", so the generalization holds where naming a
        # specific action would be a guess.
        return "approval_required"
    return "approval_required" if request.get("name") else None


def classify_interrupts(interrupts: Any) -> tuple[Optional[str], Optional[str]]:
    """Classify HITL interrupt payloads -> (``interrupt_reason``, the credit
    pause's denial).

    One authority for both: the live producer, the finalize fallback and the
    recovery scanner must never drift apart on the spelling or on which
    words a pause stamps. The reason is ``None`` when no payload carries a
    discriminator, which the column stores as NULL. The denial is the quota
    service's own words, relayed verbatim or not at all; the last pause wins.
    """
    reasons: list[str] = []
    message: Optional[str] = None
    for request in _action_requests(interrupts):
        reason = _classify_one(request)
        if reason:
            reasons.append(reason)
        if reason == INTERRUPT_REASON_CREDIT_PAUSE and isinstance(
            request.get("message"), str
        ):
            message = request["message"]
    return min(reasons, key=INTERRUPT_REASONS.index, default=None), message


#: The kind of a run that failed because the user's own machine did not
#: answer. A client words it from the connect code (``error_code``) in the
#: user's terms.
COMPUTER_UNREACHABLE = "computer_unreachable"
#: And of one whose machine answered but could not be set up to run it: the
#: frame's own sentence says why, for the machine's owner.
COMPUTER_NOT_READY = "computer_not_ready"
#: The kinds that name the user's machine, neither the model provider's fault
#: nor this service's.
COMPUTER_KINDS = frozenset({COMPUTER_UNREACHABLE, COMPUTER_NOT_READY})

#: What an error frame of ``COMPUTER_KINDS`` says of the machine beside its
#: kind, and its run row keeps for a reload: the connect code, and which
#: computer it was.
COMPUTER_FRAME_KEYS = ("error_code", "computer_id", "computer_name")

# Stamped on a run that failed because the tunnel gateway did not answer:
# the service's outage, which settling an automation's firing never counts
# against the automation.
GATEWAY_OUTAGE_META = "gateway_outage"


def computer_facts(source: Mapping[str, Any]) -> dict[str, Any]:
    """The ``COMPUTER_FRAME_KEYS`` *source* has a value for."""
    return {key: source[key] for key in COMPUTER_FRAME_KEYS if source.get(key)}
