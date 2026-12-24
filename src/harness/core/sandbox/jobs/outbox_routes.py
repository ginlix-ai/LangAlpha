"""An ended job's outbox split by the kind each line names, and each kind's
lines handed to what takes it: the one split and take loop the call that saw
the job end and a handed-off command's settle both use."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Generic, TypeVar

import structlog
from chartkit.protocol import OUTBOX_KIND as CHART_LAYER_KIND

from harness.core.sandbox.jobs.job_outbox import KIND_KEY
from harness.core.sandbox.jobs.protocol import OUTBOX_READ_MAX, Outbox

logger = structlog.get_logger(__name__)

_T = TypeVar("_T")
_R = TypeVar("_R")

# Kinds named one by one in a note before the rest are counted.
_NOTED_KINDS = 5
_CUT_NOTE = (
    f"Records past the first {OUTBOX_READ_MAX // (1024 * 1024)} MB this run "
    "published were cut off and NOT published."
)


@dataclass(frozen=True)
class OutboxRoute(Generic[_T]):
    """The lines of an outbox one taker takes, in the order written, with the
    outbox's ``truncated``, and the kinds they are."""

    key: _T
    outbox: Outbox
    kinds: tuple[str, ...]

    def unprocessed(self) -> str:
        """What the agent is told when the taker failed on these lines."""
        kinds = " and ".join(_shown_kind(kind) for kind in self.kinds)
        return (
            f"{_records(len(self.outbox.lines))} of kind {kinds} NOT published: "
            "they could not be processed. Publish them again in a moment."
        )


@dataclass(frozen=True)
class RoutedOutbox(Generic[_T]):
    """An outbox split by what takes it, in the order of each taker's first
    line, and what the agent is told of the lines none took."""

    routes: tuple[OutboxRoute[_T], ...] = ()
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class TakeFailed:
    """A taker that raised on its route's lines, and what the agent is told."""

    note: str


def route_outbox(outbox: Outbox, kinds: Mapping[str, _T]) -> RoutedOutbox[_T]:
    """Split ``outbox`` by the kind each line names under ``KIND_KEY``, each
    kind's lines to what ``kinds`` maps it to. Takers are compared by
    equality, so one taking several kinds gets them in one outbox, in the
    order written. Lines are handed on as written, the kind among their keys.

    A line that names no kind is a chart layer: chartkit writes layers so,
    which every server reads as a layer, a server from before kinds and one
    settling a job another started included.

    A cut outbox (``truncated``) is cut for every taker that gets lines,
    since the records past the cut could be of any kind, and each says so in
    its own words; when no taker gets any, the notes say so. A line of a
    kind nothing takes, and one that is not a JSON object naming its kind,
    are counted in the notes, never dropped unsaid."""
    # Takers are a pack's own objects and need not hash (a plain dataclass
    # does not), so they are kept in a list and found by kind.
    routes: list[tuple[_T, list[str], list[str]]] = []
    route_of: dict[str, int] = {}
    unknown: dict[str, int] = {}
    invalid = 0
    for line in outbox.lines:
        kind = _kind_of(line)
        if kind is None:
            invalid += 1
            continue
        taker = kinds.get(kind)
        if taker is None:
            unknown[kind] = unknown.get(kind, 0) + 1
            continue
        at = route_of.get(kind)
        if at is None:
            at = next((i for i, (key, _, _) in enumerate(routes) if key == taker), len(routes))
            if at == len(routes):
                routes.append((taker, [], []))
            route_of[kind] = at
        _, lines, seen = routes[at]
        lines.append(line)
        if kind not in seen:
            seen.append(kind)
    notes = []
    named = list(unknown.items())
    for kind, n in named[:_NOTED_KINDS]:
        notes.append(
            f"{_records(n)} of kind {_shown_kind(kind)} NOT published: "
            "nothing here takes that kind."
        )
    if len(named) > _NOTED_KINDS:
        rest = sum(n for _, n in named[_NOTED_KINDS:])
        notes.append(
            f"{_records(rest)} of {len(named) - _NOTED_KINDS} more kinds NOT published: "
            "nothing here takes those kinds."
        )
    if invalid:
        notes.append(
            f"{_records(invalid)} NOT published: not a JSON object naming its kind "
            f'under "{KIND_KEY}" (job_outbox.publish writes one).'
        )
    if outbox.truncated and not routes:
        notes.append(_CUT_NOTE)
    return RoutedOutbox(
        tuple(
            OutboxRoute(taker, Outbox(tuple(lines), outbox.truncated), tuple(seen))
            for taker, lines, seen in routes
        ),
        tuple(notes),
    )


async def take_routes(
    outbox: Outbox,
    kinds: Mapping[str, _T],
    call: Callable[[_T, Outbox], Awaitable[_R]],
) -> tuple[list[tuple[OutboxRoute[_T], _R | TakeFailed]], tuple[str, ...]]:
    """Each taker's result on its lines of ``outbox`` (``call(taker, lines)``),
    in the order of its first line, and the notes on the lines none took.
    The split parses every line, so it runs in a thread. A taker that raises
    costs its own lines alone: its result is the route's failure note."""
    routed = await asyncio.to_thread(route_outbox, outbox, kinds)
    taken: list[tuple[OutboxRoute[_T], _R | TakeFailed]] = []
    for route in routed.routes:
        try:
            taken.append((route, await call(route.key, route.outbox)))
        except Exception:
            logger.exception("job_outbox.taker_failed", kinds=route.kinds)
            note = route.unprocessed()
            # The taker would have said the outbox was cut; say it for it.
            taken.append((route, TakeFailed(f"{note} {_CUT_NOTE}" if route.outbox.truncated else note)))
    return taken, routed.notes


def well_formed(text: str) -> str:
    """``text`` with each lone surrogate replaced. A record's JSON can carry
    one (an unpaired ``\\ud800`` escape), which a taker may pass on into its
    text, and Postgres and the stream refuse a string holding one, so a
    command's end would fail on every try."""
    return text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")


def _kind_of(line: str) -> str | None:
    """The kind ``line`` names, the chart-layer kind for an object naming
    none, and None for a line that is not a JSON object or names a kind
    that is not a string. The line is parsed whole, as its taker parses it,
    so a record naming its kind twice goes where its taker reads it."""
    try:
        record = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if not isinstance(record, dict):
        return None
    kind = record.get(KIND_KEY, CHART_LAYER_KIND)
    return kind if isinstance(kind, str) else None


def _records(n: int) -> str:
    return "1 record" if n == 1 else f"{n} records"


def _shown_kind(kind: str) -> str:
    """A kind the agent's code wrote, fit for a note."""
    return repr(kind if len(kind) <= 60 else kind[:57] + "...")
