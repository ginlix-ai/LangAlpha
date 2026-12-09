"""What a handed-off command's job left in its outbox, as its finalize stores it.

Code on the computer publishes by writing lines to its job's outbox, since it
has no way to the server of its own. For a command handed off past its call,
the watcher's settle reads them when the job ends and splits them by the kind
each names, as the call would have (``take_routes``), handing each kind's
lines to the running pack that takes the kind (``ServerPart.command_outbox``).
Each checks its lines and returns what the finalize stores with the command's
end, in its transaction, so only the finalize that wins stores it, once.
Lines no pack takes are named in the report, which is all that is stored of
them.

The row keeps one list of entries for the command's caption, drawn as chart
layers, so only the staging of chartkit's chart-layer kind gives entries;
another's are dropped and the report says so.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Protocol

import src.packs as packs
from harness.core.sandbox.jobs.outbox_routes import (
    CHART_LAYER_KIND,
    TakeFailed,
    take_routes,
    well_formed,
)

if TYPE_CHECKING:
    from harness.core.sandbox.jobs.protocol import Outbox

logger = logging.getLogger(__name__)

#: Stores a staged outbox on the finalize's connection, inside a savepoint of
#: its own; raises when it cannot.
OutboxStore = Callable[[Any], Awaitable[None]]


class StagedOutbox(Protocol):
    """One job's outbox lines of the kinds one taker takes, checked and not
    yet stored.

    ``report`` is its part of the row's ``outbox_report`` once stored, which
    the command's notice carries. ``entries`` are what the row's
    ``outbox_layers`` keeps of it, which the command's caption draws as
    chart layers (``CommandReport.chart_layers``), so only the staging of
    the chart-layer kind gives them. ``unsaved_report`` replaces the report
    when the store fails, and ``label`` names what was stored in the log
    line that says so.
    """

    @property
    def report(self) -> str | None: ...

    @property
    def entries(self) -> Sequence[Any] | None: ...

    @property
    def unsaved_report(self) -> str | None: ...

    @property
    def label(self) -> str: ...

    async def prepare(self) -> OutboxStore | None:
        """Work done before the finalize's transaction opens, since it can
        take a while; the store to run inside it, None for nothing to store.
        One that raises leaves its own records unsaved and the others
        stored."""

    def emit(self) -> None:
        """Tell the live stream what was stored: only after the commit, and
        only when its store did not fail."""


@dataclass(frozen=True)
class StagedReport:
    """A staging that is only text: it stores nothing, gives no entries and
    streams nothing, so its report stands as written."""

    report: str | None
    label: str = ""
    entries: ClassVar[None] = None
    unsaved_report: ClassVar[None] = None

    async def prepare(self) -> None:
        return None

    def emit(self) -> None:
        return None


class CommandOutboxTaker(Protocol):
    """Takes the lines of the kinds a pack maps it to."""

    async def stage(self, outbox: Outbox, workspace_id: str | None) -> StagedOutbox | None:
        """Check the lines of the job's outbox it takes, for the workspace
        the job ran for; None when they come to nothing. Never raises: the
        job has ended either way, so what went wrong goes in the report."""


def kind_takers() -> Mapping[str, CommandOutboxTaker]:
    """What takes each kind of outbox line among the running packs. A kind
    two packs on disk take is refused, whether or not they run, so turning
    one on never decides who takes it. Read where a process puts its parts
    together (``src.server.builtin.check_clashes``), so a clash stops it
    before any job ends."""
    declared = packs.declared("command_outbox")
    owner: dict[str, str] = {}
    takers: dict[str, CommandOutboxTaker] = {}
    # ``all`` lists the running parts first.
    for i, (name, make) in enumerate(declared.all):
        made = make()
        if not isinstance(made, Mapping):
            raise packs.PackError(
                f"the pack {name!r} gives command_outbox as one taker; it now returns "
                "{kind: taker} (contract 2, src/packs/UPGRADING.md)"
            )
        for kind, taker in made.items():
            if kind in owner:
                raise packs.PackError(
                    f"{packs.owner_words(owner[kind], name)} both take the command "
                    f"outbox kind {kind!r}"
                )
            owner[kind] = name
            if i < len(declared.running):
                takers[kind] = taker
    return takers


async def stage(outbox: Outbox, workspace_id: str | None) -> JoinedOutbox | None:
    """What the finalize stores of a job's outbox; None when the job left
    nothing, or nothing it left comes to anything."""
    if not outbox:
        return None
    taken, notes = await take_routes(
        outbox, kind_takers(), lambda taker, lines: taker.stage(lines, workspace_id)
    )
    parts: list[StagedOutbox] = []
    caption: StagedOutbox | None = None
    dropped: list[str] = []
    for route, staged in taken:
        if isinstance(staged, TakeFailed):
            parts.append(StagedReport(staged.note))
            continue
        if staged is None:
            continue
        parts.append(staged)
        if CHART_LAYER_KIND in route.kinds:
            caption = staged
        elif staged.entries:
            logger.error(
                f"[commands] the staging of the outbox kinds {route.kinds} gave "
                "caption entries; only the chart-layer kind's may, so they are dropped"
            )
            dropped.append(
                f"The {staged.label or 'records'} this run published are not shown on "
                "the command's card, which holds chart layers."
            )
    if not parts and not notes:
        return None
    return JoinedOutbox(tuple(parts), (*dropped, *notes), caption)


@dataclass(frozen=True)
class JoinedOutbox:
    """Each taker's staging of one job's outbox, in the order of its first
    line, the notes on lines none took, and the staging whose entries the
    command's caption draws. The finalize prepares and stores each part on
    its own and passes which were saved, as ``saved``, in the parts' order."""

    parts: tuple[StagedOutbox, ...]
    notes: tuple[str, ...] = ()
    caption: StagedOutbox | None = None

    def report(self, saved: Sequence[bool]) -> str | None:
        """Each part's report, or what it says when it was not saved, then
        the notes, fit to store (``well_formed``)."""
        texts = [
            part.report if ok else _unsaved(part)
            for part, ok in zip(self.parts, saved, strict=True)
        ]
        return well_formed("\n\n".join([*(text for text in texts if text), *self.notes])) or None

    def entries(self, saved: Sequence[bool]) -> list[Any] | None:
        """The caption's entries, when its part was saved."""
        for part, ok in zip(self.parts, saved, strict=True):
            if part is self.caption and ok and part.entries:
                return list(part.entries)
        return None

    def emit(self, saved: Sequence[bool]) -> None:
        """Stream what each saved part stored; only after the commit. One
        that raises costs its own stream alone: the end has committed, and
        the row and the notice show what was stored."""
        for part, ok in zip(self.parts, saved, strict=True):
            if not ok:
                continue
            try:
                part.emit()
            except Exception:
                logger.exception(f"[commands] streaming the {part.label or 'records'} failed")


def _unsaved(part: StagedOutbox) -> str:
    if part.unsaved_report is not None:
        return part.unsaved_report
    return (
        f"The {part.label or 'records'} this run published could not be saved, "
        "so they were NOT published. Publish them again in a moment."
    )
