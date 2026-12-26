"""The hook outbox's alerts: the notices a thread is owed by its own watchers.

Each is a job a live turn takes in as a report, and one its executor gives up
waking the thread for is held for the thread's next turn rather than
dead-lettered at the attempts ceiling. The base has two: a wakeup's notice,
which a wake turn delivers when no live turn takes it in, and a background
command's held for the thread's next turn (``command_notice``), which waits
for one, since a turn of its own would start the computer again. A pack adds
the alerts its own watchers raise (``ServerPart.outbox_alerts``).

Every statement on alerts reads its types and their owed predicates from
``table()`` when it runs. A pack on disk that does not run keeps its alerts
in the lifecycle (held, parked, closed and swept as alerts, never read as an
unknown job), but nothing claims one, makes one due or offers it to a live
turn: no executor here could deliver it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from functools import lru_cache
from types import MappingProxyType
from typing import Any

import src.packs as packs
from src.packs import PackError, stored_name_problem
from src.server.database.agent_messages import (
    AGENT_MESSAGE_HOOK,
    AUTOMATION_STOPPED_HOOK,
    RECEIVER_OWED_SQL,
)
from src.server.database.runs.command_runs import COMMAND_OWED_SQL
from src.server.database.runs.command_runs import HOOK_TYPE as COMMAND_REPORT_HOOK
from src.server.database.runs.command_runs import NOTICE_HOOK_TYPE as COMMAND_NOTICE_HOOK
from src.server.database.runs.command_runs import notice_ordering_key
from src.server.database.runs.hook_jobs import (
    CALL_FALLBACK_HOOK,
    CALL_HOOK,
    MENTION_FALLBACK_HOOK,
    RESTART_RESUME_HOOK,
)
from src.server.database.thread_posts import MENTION_HOOK
from src.server.database.wakeups.contract import WAKEUP_OWED_SQL, owed_sql
from src.server.database.wakeups.contract import ordering_key as wakeup_key

#: The report-backs that are not alerts: a task's, an analyst's, a command's,
#: another agent's message, an automation's stop notice and a call to a bot
#: from a group chat.
REPORT_HOOK_TYPES = (
    "task_report_back",
    "report_back",
    COMMAND_REPORT_HOOK,
    AGENT_MESSAGE_HOOK,
    AUTOMATION_STOPPED_HOOK,
    MENTION_HOOK,
    CALL_HOOK,
)
#: The report-backs on their thread's own chain, keyed by that thread rather
#: than the thread they report on (an analyst's ``report_back``), and what
#: each one is a report of, as ``owed_report_kinds`` names it.
THREAD_CHAIN_REPORT_KINDS = {
    "task_report_back": "task",
    COMMAND_REPORT_HOOK: "command",
    AGENT_MESSAGE_HOOK: "message",
    AUTOMATION_STOPPED_HOOK: "message",
    MENTION_HOOK: "message",
    CALL_HOOK: "message",
}
THREAD_CHAIN_REPORT_TYPES = tuple(THREAD_CHAIN_REPORT_KINDS)


@dataclass(frozen=True)
class OutboxAlert:
    """One alert type.

    ``owed_sql`` says whether the notice of the job ``o`` is still owed, as
    its executor decides it. ``ordering_key`` is the key a thread's notices
    of this type run in order under, apart from the thread's other jobs.
    ``wakes``: whether a wake turn delivers it when no live turn takes it in;
    one that does not is never due, and a turn's ending only drops a hold on
    it. ``offer`` is what a pack's job offers a live turn
    (``report_back.steer``), and ``stamp`` stamps the notices a turn read as
    delivered ahead of the confirm that closes them; the base's own live in
    ``steer``.
    """

    owed_sql: str
    ordering_key: Callable[[str], str]
    wakes: bool = True
    offer: Callable[[dict], Awaitable[Any]] | None = None
    stamp: Callable[[list[dict], str], Awaitable[Any]] | None = None


BASE_ALERTS: Mapping[str, OutboxAlert] = MappingProxyType(
    {
        "wakeup": OutboxAlert(WAKEUP_OWED_SQL, wakeup_key),
        COMMAND_NOTICE_HOOK: OutboxAlert(COMMAND_OWED_SQL, notice_ordering_key, wakes=False),
    }
)

#: ``hook_outbox.hook_type`` is VARCHAR(50).
HOOK_TYPE_WIDTH = 50

# Types every alert list sits beside, so an alert named one would be read as
# both.
_RESERVED = frozenset(
    {"steer", RESTART_RESUME_HOOK, MENTION_FALLBACK_HOOK, CALL_FALLBACK_HOOK, *REPORT_HOOK_TYPES}
)


def sql_list(values: tuple[str, ...]) -> str:
    return "(" + ", ".join(f"'{v}'" for v in values) + ")"


def owed_case_sql(owed: Mapping[str, str]) -> str:
    """Whether the notice of the job ``o`` is still owed, by its type's own
    predicate; a type with none is not."""
    return (
        "(CASE o.hook_type\n"
        + "".join(f"    WHEN '{t}' THEN {sql}\n" for t, sql in owed.items())
        + "    ELSE false\nEND)"
    )


@dataclass(frozen=True, eq=False)
class AlertTable:
    """Every alert type on disk, the packs' first, and the SQL built from it."""

    #: Each type's alert: the packs' by pack name, each in its declared
    #: order, then the base's. Never in the order of ``config.yaml``, so the
    #: SQL built from it stays put when that list changes.
    alerts: Mapping[str, OutboxAlert]
    #: The types something here can deliver: the base's and the running packs'.
    running: frozenset[str]
    types: tuple[str, ...] = field(init=False)
    running_types: tuple[str, ...] = field(init=False)
    #: Every alert type, and those that run, as an SQL list.
    types_sql: str = field(init=False)
    running_types_sql: str = field(init=False)
    #: The types a turn's ending never makes due: those that never wake the
    #: thread, and those nothing here delivers.
    silent_types_sql: str = field(init=False)
    #: Whether the alert ``o`` is still owed, by its type.
    owed_sql: str = field(init=False)
    #: The dead jobs ``revive_dead_alerts`` makes due again while owed: the
    #: running alerts that wake a thread, and a command's report, a message
    #: and a stop notice, which a build that predates them knows no executor
    #: for, each with its owed predicate.
    revived_owed: Mapping[str, str] = field(init=False)
    revived_types_sql: str = field(init=False)
    revived_owed_sql: str = field(init=False)
    #: The report-back types a live turn may take in, the alerts among them,
    #: as a predicate on ``hook_type``. Every report statement names them, so
    #: none can touch a steer row, which shares the hold's lifecycle keys.
    report_types_sql: str = field(init=False)
    #: A report-back a live turn may take in: pending in any form (due,
    #: backing off, parked), not dispatched (it has its turn), not held
    #: (stamped ``steered_run_id``: already in a turn's messages) and not
    #: riding a wake turn (``rides``: the head's POST carries it). A claimed
    #: job belongs to its executor, whose POST may already be in flight.
    steerable_report_sql: str = field(init=False)

    def __post_init__(self) -> None:
        def put(name: str, value: Any) -> None:
            object.__setattr__(self, name, value)

        types = tuple(self.alerts)
        running = tuple(t for t in types if t in self.running)
        revived = {
            t: a.owed_sql for t, a in self.alerts.items() if a.wakes and t in self.running
        } | {
            COMMAND_REPORT_HOOK: COMMAND_OWED_SQL,
            AGENT_MESSAGE_HOOK: RECEIVER_OWED_SQL,
            AUTOMATION_STOPPED_HOOK: RECEIVER_OWED_SQL,
            MENTION_HOOK: RECEIVER_OWED_SQL,
            CALL_HOOK: RECEIVER_OWED_SQL,
        }
        report_types = "hook_type IN " + sql_list((*REPORT_HOOK_TYPES, *types))
        put("types", types)
        put("running_types", running)
        put("types_sql", sql_list(types))
        put("running_types_sql", sql_list(running))
        put(
            "silent_types_sql",
            sql_list(
                tuple(
                    t for t, a in self.alerts.items() if not a.wakes or t not in self.running
                )
            ),
        )
        put("owed_sql", owed_case_sql({t: a.owed_sql for t, a in self.alerts.items()}))
        put("revived_owed", MappingProxyType(revived))
        put("revived_types_sql", sql_list(tuple(revived)))
        put("revived_owed_sql", owed_case_sql(revived))
        put("report_types_sql", report_types)
        put(
            "steerable_report_sql",
            f"(status = 'pending' AND {report_types}"
            " AND NOT (payload ? 'dispatched_run_id')"
            " AND NOT (payload ? 'steered_run_id')"
            " AND NOT (payload ? 'rides'))",
        )

    def ordering_keys(self, thread_id: str, *, running: bool = False) -> list[str]:
        """The keys a thread's alerts run under, one per type; with
        ``running``, only those of the types something here delivers."""
        return [
            alert.ordering_key(str(thread_id))
            for t, alert in self.alerts.items()
            if not running or t in self.running
        ]


def table() -> AlertTable:
    """The alerts on disk; the server reads it at boot, so a pack's alert that
    clashes stops the start rather than the first statement."""
    return _table(packs.declared("outbox_alerts"), owed_sql())


@lru_cache(maxsize=8)
def _table(declared: packs.Declared, wakeup_owed: str) -> AlertTable:
    # Keyed on what the packs declare, running and not, as the wakeup kinds
    # are, so a test that runs other packs reads its own table; and on the
    # wakeup notice's owed predicate, which reads the kinds that run.
    running_packs = {name for name, _ in declared.running}
    owner: dict[str, str] = {}
    alerts: dict[str, OutboxAlert] = {}
    running = set(BASE_ALERTS)
    for pack_name, factory in sorted(declared.all, key=lambda entry: entry[0]):
        for hook_type, alert in factory().items():
            # Spliced into every alert statement's SQL, and stored in
            # ``hook_outbox.hook_type``.
            if (problem := stored_name_problem(hook_type, HOOK_TYPE_WIDTH)) is not None:
                raise PackError(
                    f"the pack {pack_name!r} declares the outbox alert {hook_type!r}, {problem}"
                )
            if hook_type in BASE_ALERTS or hook_type in _RESERVED:
                raise PackError(
                    f"the pack {pack_name!r} declares the outbox alert {hook_type!r}, "
                    f"which is a base hook type"
                )
            if hook_type in owner:
                raise PackError(
                    f"the packs {owner[hook_type]!r} and {pack_name!r} both declare "
                    f"the outbox alert {hook_type!r}"
                )
            owner[hook_type] = pack_name
            alerts[hook_type] = alert
            if pack_name in running_packs:
                running.add(hook_type)
    alerts.update(BASE_ALERTS)
    alerts["wakeup"] = replace(alerts["wakeup"], owed_sql=wakeup_owed)
    # A thread's alerts of two types on one key would run as one chain, and
    # one on the thread's own key would hold up its report-backs.
    keys: dict[str, str] = {"probe": "the thread's own chain"}
    for hook_type, alert in alerts.items():
        key = alert.ordering_key("probe")
        if key in keys:
            raise PackError(
                f"the outbox alert {hook_type!r} runs under the ordering key {key!r}, "
                f"as {keys[key]} does"
            )
        keys[key] = repr(hook_type)
    return AlertTable(alerts=MappingProxyType(alerts), running=frozenset(running))
