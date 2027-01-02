"""What a wakeup's notice is in the outbox, and when it is still owed.

A wakeup stays armed until its last fire (``fired`` for a one-shot,
``finished`` once a series' last slot is consumed), its window passes
(``expired``), or someone cancels it. Every one of those transitions is a
guarded UPDATE, so the sweep and the price monitor running in each worker can
race on one row and exactly one wins.

A fire's notice is a ``wakeup`` job in ``hook_outbox``, enqueued on the same
transaction as the UPDATE that makes it due and keyed by the slot it reports,
so a claimed fire can never lose its notice to a crash and two claims of one
slot can never send two. Whoever puts a notice in front of the model, the
running turn or a wake turn, stamps it delivered on the row, and a job whose
notice is delivered, or whose wakeup a forced cancel ended, is not owed
(``owed_sql``).

A timer with a ``check_spec`` enqueues a ``wakeup_check`` job instead, on a
key of its own so a slow look holds up no other notice of the thread. The
slot's look is settled once (``fire.settle_check``): it is logged, and
either enqueues the slot's notice or stamps the slot delivered to no run.

Lock order, everywhere a statement takes more than one: wakeup rows in id
order, then their notice jobs, heads before riders and each in id order
(``ORDER BY (payload ? 'rides'), hook_outbox_id``). A statement that holds,
settles or frees a wake's riders takes its one head first and the riders
after it, and gathering skips a rider someone else holds rather than wait on
it, so a cancel racing a wake turn queues behind it instead of deadlocking.

The one module of this package ``runs/outbox.py`` imports, which is why it
opens no connection and reaches no service.
"""

from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Dict, List, Literal, Mapping, Optional, Sequence, Tuple, get_args

from src.server.database.runs.hook_jobs import HookJob
from src.server.utils.pg_sanitize import normalize_uuid

HOOK_TYPE = "wakeup"
# The look a wakeup with a ``check_spec`` takes before its notice exists.
CHECK_HOOK_TYPE = "wakeup_check"
#: How often the looks of one series may wake its thread; the last of them
#: ends it (``fire.settle_check``), with this as its ``stop_reason``.
MAX_WAKES = 24
SPENT = "woke"

Kind = Literal["at", "cron", "price", "order"]
Notice = Literal["fire", "lapse"]
CancelledBy = Literal["agent", "user", "setting_off", "disabled", "archive", "workspace"]
Outcome = Literal["cancelled", "cancelled_in_flight", "too_late", "not_pending"]

CANCELLERS = frozenset(get_args(CancelledBy))
# The cancels that end a wakeup outright, a notice past recall included,
# since nothing should arrive after them: a thread archived or a workspace
# deleted gets no turn, and ``disabled`` is delivery's own check on the
# notice it is holding, finding the setting off.
FORCED_CANCELLERS: Tuple[CancelledBy, ...] = ("disabled", "archive", "workspace")

_KIND_COLUMNS = (
    "symbol", "market", "price_kind", "price_value", "pct_from", "armed_price",
    "fired_price", "warn_at", "warned_at", "lapse_delivered_at",
    "lapse_delivered_run_id", "expires_at", "attempt_id", "vendor_order_id",
    "baseline_filled_qty", "order_outcome",
)
_FIRE_COLUMNS = ("last_fired_at", "status", *_KIND_COLUMNS, "price_unit")

_COLUMN_NAMES = (
    "wakeup_id", "short_id", "conversation_thread_id", "user_id", "label", "kind",
    "timezone", "cron", "until_at", "schedule", "stop_reason", "next_fire_at",
    "fires_done", "last_fired_seq", "delivered_seq", "last_fired_at",
    "delivered_at", "delivered_run_id", *_KIND_COLUMNS,
    "status", "cancelled_by", "cancelled_at", "created_at", "updated_at",
    # Last, so a pack that reads the row by position finds the rest where they were.
    "price_unit",
    "check_spec", "check_log",
)


def cols(alias: str = "") -> str:
    """The row's columns, qualified when the statement joins a table that
    shares some of their names."""
    prefix = f"{alias}." if alias else ""
    return ", ".join(prefix + name for name in _COLUMN_NAMES)


WAKEUP_COLUMNS = cols()

_UUID_PATTERN = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
_FORCED_SQL = ", ".join(f"'{by}'" for by in FORCED_CANCELLERS)


def _seq_sql(o: str) -> str:
    """The slot the job ``o`` reports, NULL when its payload is malformed."""
    return (
        f"CASE WHEN {o}.payload->>'seq' ~ '^[0-9]{{1,9}}$'"
        f" THEN ({o}.payload->>'seq')::int END"
    )


def _unread_seq_sql(o: str, w: str) -> str:
    seq = _seq_sql(o)
    return f"({seq} > {w}.delivered_seq AND {seq} <> ALL({w}.delivered_ahead))"


def _owed_sql(lapse_extra: str) -> str:
    return f"""EXISTS (
    SELECT 1 FROM wakeups wk
    WHERE wk.wakeup_id = CASE
            WHEN o.payload->>'wakeup_id' ~* '{_UUID_PATTERN}'
            THEN (o.payload->>'wakeup_id')::uuid
        END
      AND CASE o.payload->>'notice'
            WHEN 'fire' THEN {_unread_seq_sql("o", "wk")}
                AND (wk.cancelled_by IS NULL
                     OR wk.cancelled_by NOT IN ({_FORCED_SQL}))
            WHEN 'lapse' THEN wk.status = 'armed'
                AND wk.lapse_delivered_at IS NULL
                AND wk.expires_at > NOW(){lapse_extra}
            ELSE false
        END
)"""


# Whether the notice of the job ``o`` is still owed: a fire until its slot is
# delivered, unless a forced cancel ended its wakeup; a lapse reminder while
# its price can still hit. Any other cancel closes every notice job it can
# still reach, so a fire job left behind one is past recall and arrives as the
# cancel promised. The casts are guarded so a malformed payload reads as not
# owed rather than failing the statement it sits in.
WAKEUP_OWED_SQL = _owed_sql("")


def _kinds():
    from src.tools.wakeups import kinds

    return kinds


def owed_sql() -> str:
    """``WAKEUP_OWED_SQL`` as this deployment reads it, which every statement
    on notice jobs splices in.

    A lapse reminder of a kind whose pack does not run is not owed: it asks
    the agent to set again a kind it can no longer set, so its job closes
    unread wherever it is next looked at, rather than wake a thread or wait
    on its turns. A fire of such a kind is still owed, said in the base's
    plain words.
    """
    kinds = _kinds()
    return _owed_for(tuple(k for k in kinds.pack_kinds() if not kinds.runs(k)))


@lru_cache(maxsize=8)
def _owed_for(idle: tuple[str, ...]) -> str:
    # Keyed on the kinds, which the registry checked are plain stored names.
    if not idle:
        return WAKEUP_OWED_SQL
    names = ", ".join(f"'{kind}'" for kind in idle)
    return _owed_sql(f"\n                AND wk.kind NOT IN ({names})")


# A notice job past recall: claimed by an executor, held by a running turn
# that is about to show it, riding a wake turn already dispatched, or carried
# by a wake POST that got no answer, which may yet be admitted with it. That
# mark (``unanswered``) stays on the head, and a rider a refusal held reads it
# through the head it rode.
TOO_LATE_SQL = (
    "(o.status = 'claimed' OR o.payload ? 'steered_run_id' OR o.payload ? 'rides'"
    " OR o.payload ? 'unanswered'"
    " OR EXISTS (SELECT 1 FROM hook_outbox h"
    " WHERE h.hook_outbox_id = (o.payload->>'rode')::uuid"
    " AND h.payload ? 'unanswered'))"
)


def open_sql(a: str) -> str:
    """Open, for the listing and a cancel of everything: still able to fire,
    or fired with a notice the agent has not read."""
    return (
        f"({a}.status = 'armed' OR ({a}.last_fired_seq > {a}.delivered_seq"
        f" AND {a}.status <> 'cancelled'))"
    )


def pending_sql(a: str = "") -> str:
    """Still able to fire, which is what the cap counts. A price or an order
    past its window reads as closed before the sweep closes it, as every
    reader shows it."""
    p = f"{a}." if a else ""
    return f"({p}status = 'armed' AND ({p}expires_at IS NULL OR {p}expires_at > NOW()))"


def jobs_of_sql(o: str, w: str) -> str:
    """The job ``o`` is one of the wakeup ``w``'s notices."""
    return (
        f"({o}.conversation_thread_id = {w}.conversation_thread_id"
        f" AND {o}.ordering_key = '{HOOK_TYPE}:' || {w}.conversation_thread_id::text"
        f" AND {o}.hook_type = '{HOOK_TYPE}'"
        f" AND {o}.payload->>'wakeup_id' = {w}.wakeup_id::text)"
    )


def unread_fire_sql(o: str, w: str) -> str:
    """The job ``o`` reports a fire of ``w`` the agent has not read."""
    return f"({o}.payload->>'notice' = 'fire' AND {_unread_seq_sql(o, w)})"


def kind_columns_sql(w: str) -> str:
    """The columns the running kinds add to a read of the wakeup ``w``
    (``WakeupKind.read_column``), each after a comma, to follow the row's own
    columns; empty for none. Every reader of a kind's row describes it with
    them, so each read carries them rather than reading them after."""
    return "".join(f", {column}" for column in _kinds().read_columns(w))


def ordering_key(thread_id: str) -> str:
    """A thread's notices run in order, apart from its other jobs, so a parked
    notice never holds up a subagent's report-back."""
    return f"{HOOK_TYPE}:{thread_id}"


def fire_key(wakeup_id: str, seq: int) -> str:
    return f"{HOOK_TYPE}:{wakeup_id}:fire:{seq}"


def lapse_key(wakeup_id: str) -> str:
    return f"{HOOK_TYPE}:{wakeup_id}:lapse"


def notice_job(row: Dict[str, Any], notice: Notice, seq: int) -> HookJob:
    """The job a notice is put in front of the model by."""
    thread_id = str(row["conversation_thread_id"])
    wakeup_id = str(row["wakeup_id"])
    snapshot = {}
    # A kind that stays armed can fire again before this notice is delivered.
    # Timers already retain their slots in the schedule. Keep the event data
    # for other recurring fires, never identity, routing or delivery state.
    if notice == "fire" and row.get("status") == "armed" and not row.get("schedule"):
        values = normalize(row) or {}
        snapshot["fire_snapshot"] = {
            key: value.isoformat() if isinstance(value, datetime) else value
            for key in _FIRE_COLUMNS if (value := values.get(key)) is not None
        }
    return HookJob(
        hook_type=HOOK_TYPE,
        idempotency_key=(
            fire_key(wakeup_id, seq) if notice == "fire" else lapse_key(wakeup_id)
        ),
        payload={
            **snapshot,
            "wakeup_id": wakeup_id,
            "notice": notice,
            "seq": seq,
            "thread_id": thread_id,
            "user_id": row["user_id"],
        },
        ordering_key=ordering_key(thread_id),
    )


def check_job(row: Mapping[str, Any], seq: int) -> HookJob:
    """The look owed before the notice of the slot ``seq``."""
    wakeup_id = str(row["wakeup_id"])
    return HookJob(
        hook_type=CHECK_HOOK_TYPE,
        idempotency_key=f"{CHECK_HOOK_TYPE}:{wakeup_id}:{seq}",
        payload={"wakeup_id": wakeup_id, "seq": seq, "user_id": row["user_id"]},
        ordering_key=f"{CHECK_HOOK_TYPE}:{wakeup_id}",
    )


def check_of(row: Mapping[str, Any], seq: int) -> Optional[Dict[str, Any]]:
    """What the slot ``seq``'s look found, or None while it has not settled."""
    return next((e for e in row.get("check_log") or () if e.get("seq") == seq), None)


def being_checked(row: Mapping[str, Any]) -> bool:
    """Whether the wakeup's latest fire still waits on its look."""
    seq = int(row.get("last_fired_seq") or 0)
    return bool(row.get("check_spec")) and seq > int(row.get("delivered_seq") or 0) and check_of(row, seq) is None


def event_row(row: Mapping[str, Any], payload: Mapping[str, Any]) -> Mapping[str, Any]:
    """Render a queued event with its own values and the current wakeup's identity."""
    event = payload.get("fire_snapshot")
    if not isinstance(event, dict):
        return row
    values = {key: event.get(key) for key in _FIRE_COLUMNS}
    for key in _FIRE_COLUMNS:
        if key.endswith("_at"):
            values[key] = as_datetime(values[key])
    return {**row, **values}


def canonical_uuid(value: Any) -> Optional[str]:
    """``value`` as Postgres spells a uuid, or None. Python reads forms
    Postgres refuses (``urn:uuid:``, odd hyphen layouts), so an id is passed
    on and matched in this spelling only."""
    return normalize_uuid(str(value).strip())


def is_uuid(value: Any) -> bool:
    return canonical_uuid(value) is not None


def uuids(values: Sequence[Any]) -> List[str]:
    return [u for u in map(canonical_uuid, values) if u is not None]


def normalize(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """String ids and float prices: rows cross into JSON payloads and tool
    text, where a UUID or a Decimal is a trap. A pack's kind reads its
    own row last (``WakeupKind.read_row``)."""
    if row is None:
        return None
    out = dict(row)
    for key in ("wakeup_id", "conversation_thread_id", "delivered_run_id",
                "lapse_delivered_run_id", "attempt_id"):
        if out.get(key) is not None:
            out[key] = str(out[key])
    for key in ("price_value", "armed_price", "fired_price", "baseline_filled_qty"):
        if out.get(key) is not None:
            out[key] = float(out[key])
    if out.get("schedule") is not None:
        out["schedule"] = list(out["schedule"])
    handler = _kinds().handler(out.get("kind"))
    return out if handler is None or handler.read_row is None else handler.read_row(out)


# Readers for a value off a row or out of a JSON payload, where a time can
# arrive as ISO text and a number as a Decimal or a string.


def as_datetime(value: Any) -> Optional[datetime]:
    """Aware; a naive time is UTC."""
    if isinstance(value, str) and value:
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return None


def as_float(value: Any) -> Optional[float]:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None

def plan_reset_of(hold: Any) -> Optional[datetime]:
    """When the Claude plan resets that a notice's ``plan_hold`` waits for;
    None where there is no hold, or Claude named no reset and the hold runs
    to its own bound."""
    if not isinstance(hold, dict) or hold.get("known") is False:
        return None
    return as_datetime(hold.get("reset_at"))
