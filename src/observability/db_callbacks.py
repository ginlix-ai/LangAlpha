"""DB-backed ObservableCounter callbacks for LLM token + cost metrics.

Every worker reports the whole table's totals, so a restart or a second worker
changes no series' value. Each reads all of ``conversation_usages`` at its first
export and once a day, and otherwise only the newest rows (``_RunningTotal``).

Sync psycopg connection (reused, lazy) because OTel callbacks are sync; DB
failures swallow to debug-log so a transient blip doesn't break export.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterable

from opentelemetry.metrics import CallbackOptions, Observation

logger = logging.getLogger(__name__)


_conn = None  # lazy module-level sync psycopg connection
_conn_lock = threading.Lock()  # callbacks fire from the OTel exporter thread


def _connect():
    """Open a sync psycopg connection from DB_* env vars (autocommit).

    Uses kwargs (not a DSN string) so passwords containing spaces, '=', or
    backslashes don't silently break libpq parsing.
    """
    import psycopg

    from src.utils.postgres_conninfo import connection_kwargs, postgres_target

    return psycopg.connect(**connection_kwargs(postgres_target("DB_")), autocommit=True)


def _get_conn():
    """Return the shared sync connection, opening or reopening as needed.

    The lock prevents two concurrent callbacks both seeing ``_conn is None``
    and leaking a connection.
    """
    global _conn
    with _conn_lock:
        if _conn is None or _conn.closed:
            _conn = _connect()
        return _conn


def _reset_conn() -> None:
    """Drop the cached connection so the next callback reopens it."""
    global _conn
    with _conn_lock:
        _conn = None


# How long after its ``created_at`` a usage row may still commit and be counted.
# The writer stamps the row inside the transaction that inserts it, so the gap is
# that transaction's length, plus any clock difference between hosts.
_COMMIT_WINDOW = timedelta(minutes=10)

# How long a remembered total is built on before the whole table is summed anew,
# which takes in what the window missed: a later commit, a row changed by hand.
_RESUM_S = 24 * 3600

_Totals = dict[tuple[str, ...], list[Decimal]]


def _add(totals: _Totals, key: tuple[str, ...], sums: list[Decimal]) -> None:
    held = totals.get(key)
    totals[key] = [a + b for a, b in zip(held, sums)] if held else sums


class _RunningTotal:
    """Sums over ``conversation_usages`` that read each row's JSON only while it
    is new.

    Rows older than ``_COMMIT_WINDOW`` are added once to a remembered total,
    which holds because usage rows are write-once. Newer ones are summed again
    at every read, since a row stamped before them may still commit.

    ``query`` selects ``sums, settled, *labels``, with ``{since}`` for the rows
    to read and ``%(cut)s`` for the time before which a row is settled.
    """

    def __init__(self, query: str) -> None:
        self._query = query
        self._settled: _Totals = {}
        self._since: datetime | None = None
        self._summed_at = 0.0
        self._lock = threading.Lock()  # a shutdown flush may meet an export

    def read(self) -> _Totals:
        with self._lock:
            cut = datetime.now(timezone.utc) - _COMMIT_WINDOW
            now = time.monotonic()
            whole = self._since is None or now - self._summed_at >= _RESUM_S
            if whole:
                since = "TRUE"
            else:
                # A clock set back must not reopen rows already added.
                cut = max(cut, self._since)
                # Served by idx_usages_user_timestamp: Postgres 18 skips from
                # user to user, an older one walks the index.
                since = "created_at >= %(since)s"
            rows = _get_conn().execute(
                self._query.format(since=since), {"since": self._since, "cut": cut}
            ).fetchall()

            settled = {} if whole else dict(self._settled)
            totals = dict(settled)
            for sums, is_settled, *labels in rows:
                key = tuple(labels)
                _add(totals, key, sums)
                if is_settled:
                    _add(settled, key, sums)
            self._settled, self._since = settled, cut
            if whole:
                self._summed_at = now
            return totals


# input_tokens in the source JSONB already includes the cached portion
# (OpenAI/Anthropic convention) — subtract cached so input + cached + output
# don't double-count.
_llm_tokens = _RunningTotal("""
SELECT
  ARRAY[
    SUM(GREATEST(
      0,
      (m.value->>'input_tokens')::bigint
        - COALESCE((m.value->>'cached_tokens')::bigint, 0)
    )),
    SUM(COALESCE((m.value->>'cached_tokens')::bigint, 0)),
    SUM(COALESCE((m.value->>'output_tokens')::bigint, 0))
  ] AS sums,
  COALESCE(created_at < %(cut)s, TRUE) AS settled,
  m.key AS model,
  CASE WHEN is_byok THEN 'byok' ELSE 'platform' END AS billing_type
FROM conversation_usages,
     jsonb_each(token_usage->'by_model') AS m
WHERE {since}
GROUP BY settled, m.key, is_byok
""")


def llm_tokens_observe(options: CallbackOptions) -> Iterable[Observation]:
    """Yield one Observation per (model, billing_type, kind) tuple."""
    try:
        totals = _llm_tokens.read()
    except Exception as exc:  # noqa: BLE001
        logger.debug("llm_tokens_observe DB read failed: %s", exc)
        _reset_conn()
        return []

    out: list[Observation] = []
    for (model, billing_type), sums in totals.items():
        base = {"model": model or "unknown", "billing_type": billing_type}
        for kind, tokens in zip(("input", "cached", "output"), sums):
            if tokens:
                out.append(Observation(int(tokens), {**base, "kind": kind}))
    return out


# Credits by billing_type + kind. token_credits applies only to platform-billed
# rows (BYOK keys pay externally); infrastructure_credits applies to both.
_credits = _RunningTotal("""
SELECT
  ARRAY[SUM(token_credits), SUM(infrastructure_credits)] AS sums,
  COALESCE(created_at < %(cut)s, TRUE) AS settled,
  CASE WHEN is_byok THEN 'byok' ELSE 'platform' END AS billing_type
FROM conversation_usages
WHERE {since}
GROUP BY settled, is_byok
""")


def credits_observe(options: CallbackOptions) -> Iterable[Observation]:
    """Yield one Observation per (billing_type, kind) tuple."""
    try:
        totals = _credits.read()
    except Exception as exc:  # noqa: BLE001
        logger.debug("credits_observe DB read failed: %s", exc)
        _reset_conn()
        return []

    out: list[Observation] = []
    for (billing_type,), sums in totals.items():
        for kind, credits in zip(("token", "infrastructure"), sums):
            if credits > 0:
                out.append(Observation(float(credits), {"billing_type": billing_type, "kind": kind}))
    return out
