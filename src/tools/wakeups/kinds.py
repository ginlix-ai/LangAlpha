"""The kinds of wakeup: the base kinds the wakeup service fires itself, and
what each pack kind brings to the generic code that stores, sweeps, lists and
cancels every kind's rows.

A pack names its kinds (``ServerPart.wakeup_kinds``) and gives a handler for
each (``ServerPart.wakeup_handlers``). The generic code asks here rather than
naming a kind, so a deployment without the pack still lists and cancels the
rows it left behind (``handler``), and sweeps and hints only for the kinds
something here runs (``sweeps``, ``changed_hooks``).

Names only reach the tool (``offered``): building it calls no handler factory.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Protocol

import src.packs as packs
from src.packs import PackError, stored_name_problem, wakeup_kinds
from src.tools.wakeups.wording import ALL_KINDS

if TYPE_CHECKING:
    from src.server.database.wakeups.arm import WakeupSpec
    from src.server.database.wakeups.cancel import CancelOutcome
    from src.server.models.wakeup import WakeupOut
    from src.server.services.wakeups.message import WakeNotice
    from src.server.contracts.wakeup_clock import Zone

#: The kinds the wakeup service fires itself; a pack adds the ones its own
#: services fire.
BASE_KINDS = ("at", "cron")

#: ``wakeups.kind`` is VARCHAR(10).
KIND_WIDTH = 10


class NoticeDetail(Protocol):
    """A pack kind's part of a fire's notice, sent under the kind's own key."""

    @property
    def timezone(self) -> str | None:
        """The clock the notice's times read on when its row names none."""

    def to_json(self) -> dict[str, Any]:
        """What the reader is sent."""


class LegacyRows(Protocol):
    """Rows a kind still serves from before it was a wakeup, which the panel
    lists beside the kind's own and is the only place left to cancel."""

    async def list(self, thread_id: str, now: datetime) -> List[WakeupOut]:
        """The thread's rows in the listing's shape, in any order."""

    async def cancel(self, thread_id: str, row_id: str | None) -> List[CancelOutcome]:
        """End one row by id, or every open one on the thread with None; an
        outcome per row it ended, none for an id it does not hold."""

    async def cancel_workspace(self, workspace_id: str) -> List[str]:
        """End every open row in a workspace; the threads it touched."""


@dataclass(eq=False)
class SetEntry:
    """One trigger entry of a ``schedule_wakeup`` call on its way to a row.

    ``ask`` is what the kind's ``check`` made of it; its ``resolve`` fills in
    ``spec``, or ``problems`` when it cannot be set, ``fields`` what the
    kind's lines read off the row beyond its stored columns, ``reading`` what
    a set line shows beside it, and ``state`` anything of its own between
    steps.
    """

    kind: Optional[str] = None
    label: Optional[str] = None
    ask: Any = None
    spec: Optional[WakeupSpec] = None
    problems: List[str] = field(default_factory=list)
    fields: Dict[str, Any] = field(default_factory=dict)
    reading: Any = None
    state: Any = None

    def row_of(self, row: Mapping[str, Any]) -> Dict[str, Any]:
        """``row`` (or a spec read as one) as the renderers read it."""
        return {**row, **self.fields}


@dataclass(frozen=True)
class SetCall:
    """What a kind's ``resolve`` reads about the call its entries came in.

    ``entries`` is every entry of the call in the order the arm fills slots
    in, those of the base kinds and of the kinds before this one in
    ``pack_kinds`` already resolved. ``own_data`` is whether the turn may
    read the sender's own accounts, which a shared workspace's turn may not.
    """

    thread_id: str
    user_id: Any
    user_tz: str
    now: datetime
    own_data: bool
    entries: tuple[SetEntry, ...]


@dataclass(frozen=True, kw_only=True)
class WakeupKind:
    """What one pack kind brings, each member optional.

    Setting one: ``check`` reads the entry's field as the schema validated it
    (``check(value, *, label, zone, own_zone)``, ``own_zone`` whether the
    entry named its timezone) into the kind's ask, with no I/O, or raises the
    tool's ``Refused``; ``resolve`` then gets every entry of the kind in a
    call at once, so it can batch its reads, and the call (``SetCall``). A
    kind missing either is refused by name.

    ``changed`` is told that a thread's rows of the kind changed, best effort.
    ``sweep`` is the kind's share of each sweeper pass, its counts by name.
    ``readings`` reads, for a batch of the kind's armed rows, what the listing
    shows beside each (``{wakeup_id: reading}``), within a time limit, and
    with ``lines_only`` only for the rows whose line shows one; ``out`` gives
    the listing's extra fields for a row and its reading (None when none was
    read). A row past its window shows ``expired_state``.
    ``legacy`` serves the kind's rows from before wakeups.

    ``read_column`` gives a column every read of the table carries for the
    kind's rows, from the table's alias in the read: a select-list item with
    its own name, such as what a row of the pack's own table says about the
    row. Only a running kind's is read, so a deployment where its pack does
    not run reads none of the pack's tables, and its rows come without it.

    ``read_row`` returns the kind's row as every reader gets it, so a pack can
    keep beside a value what tells how to read it. It answers whether or not
    the pack runs, and may be called again with what it returned.

    A fire's notice: ``notice`` builds the kind's part of it from the row and
    the notice's name, ``prefetch`` reads what its line needs first (within
    ``timeout``, None when it cannot), and ``wake_line`` words it from the
    WakeNotice, what was read and the user's zone, with no label prefix.

    A row said back to the agent: ``body`` is its part of a set or pending
    line (``reading`` as ``readings`` gives it, or None), ``what`` its short
    description (``parens`` for the form a list of cancels shows), ``zone``
    the clock its times read on when it is not the row's own (None to fall
    back on that), and ``fired_detail`` what a fired row adds to its line.
    The base gives a plain line naming the kind where one is missing.
    """

    check: Callable[..., Any] | None = None
    resolve: Callable[[Sequence[SetEntry], SetCall], Awaitable[None]] | None = None
    changed: Callable[[str], Awaitable[None]] | None = None
    sweep: Callable[[], Awaitable[Mapping[str, int]]] | None = None
    readings: Callable[..., Awaitable[Mapping[str, Any]]] | None = None
    out: Callable[[Mapping[str, Any], Any], Mapping[str, Any]] | None = None
    expired_state: Literal["expired", "lapsed"] = "expired"
    legacy: LegacyRows | None = None
    notice: Callable[[Mapping[str, Any], str], NoticeDetail] | None = None
    prefetch: Callable[..., Awaitable[Any]] | None = None
    wake_line: Callable[[WakeNotice, Any, str], str] | None = None
    body: Callable[[Mapping[str, Any], datetime, str, Any], str] | None = None
    what: Callable[[Mapping[str, Any], str, bool], str] | None = None
    zone: Callable[[Mapping[str, Any], datetime], Zone | None] | None = None
    fired_detail: Callable[[Mapping[str, Any]], str] | None = None
    read_column: Callable[[str], str] | None = None
    read_row: Callable[[dict[str, Any]], dict[str, Any]] | None = None


def offered() -> tuple[str, ...]:
    """The kinds of wakeup this deployment fires: the base kinds, then the
    loaded packs'. The server reads it at boot, so a pack kind nothing here
    can offer stops the start, not a turn."""
    return _offered(wakeup_kinds())


@lru_cache(maxsize=8)
def _offered(added: tuple[str, ...]) -> tuple[str, ...]:
    # Keyed on what the packs declare, so a test that runs other packs reads
    # its own answer and nothing has to be reset.
    for kind in added:
        if kind in BASE_KINDS:
            raise PackError(f"a pack declares the wakeup kind {kind!r}, which is a base kind")
        if kind not in ALL_KINDS:
            raise PackError(
                f"a pack declares the wakeup kind {kind!r}, which schedule_wakeup has no wording for"
            )
    return (*BASE_KINDS, *added)


@dataclass(frozen=True)
class _Registry:
    #: Every pack kind on disk: packs by name, each in its declared order.
    pack_kinds: tuple[str, ...]
    #: Each of those kinds' handler, whether or not its pack runs.
    handlers: Mapping[str, WakeupKind]
    #: The pack kinds of the running packs, in ``pack_kinds`` order.
    running: tuple[str, ...]


def registry() -> _Registry:
    """The pack kinds on disk and their handlers; the server reads it at boot
    so a pack whose handlers do not match its kinds stops the start."""
    return _registry(packs.declared("wakeup_kinds"), packs.declared("wakeup_handlers"))


@lru_cache(maxsize=8)
def _registry(names: packs.Declared, factories: packs.Declared) -> _Registry:
    # Keyed on what the packs declare, running and not, as the connector
    # families are, so a test that runs other packs reads its own kinds.
    declared = dict(names.all)
    made = dict(factories.all)
    running_packs = {name for name, _ in names.running}
    pack_kinds: list[str] = []
    handlers: dict[str, WakeupKind] = {}
    running: list[str] = []
    for pack_name in sorted(set(declared) | set(made)):
        kinds = tuple(declared.get(pack_name, ()))
        for kind in kinds:
            # Spliced into the sweep's SQL and stored in ``wakeups.kind``,
            # and a base kind's rows are the wakeup service's own to close.
            if (problem := stored_name_problem(kind, KIND_WIDTH)) is not None:
                raise PackError(
                    f"{packs.owner_words(pack_name)} declares the wakeup kind {kind!r}, {problem}"
                )
            if kind in BASE_KINDS:
                raise PackError(
                    f"{packs.owner_words(pack_name)} declares the wakeup kind {kind!r}, "
                    f"which is a base kind"
                )
        factory = made.get(pack_name)
        if factory is None:
            if kinds:
                raise PackError(
                    f"{packs.owner_words(pack_name)} declares the wakeup kinds {list(kinds)} "
                    f"and no wakeup handlers for them"
                )
            continue
        given = dict(factory())
        if sorted(given) != sorted(kinds):
            raise PackError(
                f"{packs.owner_words(pack_name)} gives wakeup handlers for {sorted(given)}, "
                f"and declares the wakeup kinds {sorted(kinds)}"
            )
        for kind in kinds:
            pack_kinds.append(kind)
            handlers[kind] = given[kind]
            if pack_name in running_packs:
                running.append(kind)
    return _Registry(pack_kinds=tuple(pack_kinds), handlers=handlers, running=tuple(running))


def pack_kinds() -> tuple[str, ...]:
    """Every pack kind on disk, packs by name and each pack's in the order it
    declares them: never the order of ``config.yaml``, so what is built from
    it (an SQL list, a JSON key order) stays put when that list changes."""
    return registry().pack_kinds


def handler(kind: str) -> WakeupKind | None:
    """The handler of a pack kind whether or not its pack runs, since rows of
    a kind no longer fired still list and cancel; None for a base kind or an
    unknown one."""
    return registry().handlers.get(kind)


def runs(kind: str) -> bool:
    """Whether the pack that fires ``kind`` runs here."""
    return kind in registry().running


def read_columns(alias: str) -> tuple[str, ...]:
    """The running kinds' columns for a read of the table aliased ``alias``,
    in ``pack_kinds`` order, each once however many kinds give it."""
    reg = registry()
    columns: list[str] = []
    for kind in reg.running:
        make = reg.handlers[kind].read_column
        if make is not None and (column := make(alias)) not in columns:
            columns.append(column)
    return tuple(columns)


def sweeps() -> tuple[tuple[str, Callable[[], Awaitable[Mapping[str, int]]]], ...]:
    """The running kinds' sweeps, in ``pack_kinds`` order."""
    reg = registry()
    return tuple(
        (kind, sweep)
        for kind in reg.running
        if (sweep := reg.handlers[kind].sweep) is not None
    )


def changed_hooks() -> tuple[Callable[[str], Awaitable[None]], ...]:
    """The running kinds' ``changed`` hooks, each once however many kinds
    share it, so a thread is told of a change once."""
    reg = registry()
    seen: list[Callable[[str], Awaitable[None]]] = []
    for kind in reg.running:
        hook = reg.handlers[kind].changed
        if hook is not None and not any(hook is other for other in seen):
            seen.append(hook)
    return tuple(seen)


def hinted(kinds: Iterable[str]) -> bool:
    """Whether a change to rows of ``kinds`` is one a running kind is told of."""
    reg = registry()
    return any(k in reg.running and reg.handlers[k].changed is not None for k in kinds)


def legacies() -> tuple[LegacyRows, ...]:
    """Every pack kind's older rows it still serves, running or not, in
    ``pack_kinds`` order."""
    reg = registry()
    return tuple(
        legacy for kind in reg.pack_kinds if (legacy := reg.handlers[kind].legacy) is not None
    )
