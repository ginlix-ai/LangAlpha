"""What a fetch, a delta or live ticks do to a stored bar series, and the
generation that tells one stored series from the next.

Every writer of the bar series cache (the sync fill, the delta refresh and
its whole refetches, the WebSocket flush and its REST backfill) asks
:func:`decide` what its bars do to the series stored under a key, and writes
through :func:`write_series`, so one rule decides and one fence writes.

A stored series is on a *resolved basis*: its publisher, price treatment,
tier and feed scope, each what the series stated, else what its publisher
declares (a series stating no scope is the consolidated tape's). Two series'
bars compare when their resolved treatment and feed scope are equal
(:meth:`SeriesBasis.compares`); what a series left unsaid decides only which
fields it states on the wire.

The *generation* of a key counts the series stored under it that do not
compare with the one before, or rewrite its history. It lives in its own
counter (:func:`generation_key`) beside a record of the last stored series'
basis, the newest final bars REST gave it and the newest bar its readers hold
(:func:`lineage_key`). Every write of the data key gives both the data key's
TTL plus :data:`LINEAGE_MARGIN`, so they outlive it: a refill after the data
key expired still knows what it replaces, and the revision a reader sees
(the generation) is not reused for another series while that reader polls.

Every write is one script, fenced on what its writer read: it lands only
while the generation and the key's write count (:func:`sequence_key`) still
read as they did, counts itself, moves the generation in the same script
when the decision starts a new one, and writes the series, its record, its
pin and any hold together. A write any other write beat is refused whole,
and its writer decides again on what is stored now (:data:`WRITE_TRIES`).
"""

from __future__ import annotations

import logging
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, NamedTuple, Optional, Tuple

from market_protocol.enums import FeedScope, PriceTreatment, Tier

from src.data_client.normalize import SeriesBasis, StatedLineage, ref_for_key
from src.server.services.cache._ohlcv_envelope import (
    _bar_time,
    _parse_envelope,
    splice_is_discontinuous,
    stored_basis,
)

logger = logging.getLogger(__name__)

# How long a key's generation and the record of its last series outlive the
# data key last written with them: the pin's lifetime. A client holding a
# revision and silent for longer than this after the data key lapsed may find
# the generation counting again from 0.
LINEAGE_MARGIN = 7 * 24 * 3600

# How many times a writer another worker beat decides again before it gives up.
WRITE_TRIES = 3


def lineage_ttl(ttl: int) -> int:
    """The TTL of a key's generation and record written with a data key of *ttl*."""
    return max(ttl, 0) + LINEAGE_MARGIN


def generation_key(cache_key: str) -> str:
    """The counter holding *cache_key*'s generation (absent: 0)."""
    return f"series-gen:{cache_key}"


def sequence_key(cache_key: str) -> str:
    """The count of writes of *cache_key* (absent: 0), which fences each one."""
    return f"series-seq:{cache_key}"


def lineage_key(cache_key: str) -> str:
    """The record of the basis of the last series stored under *cache_key*."""
    return f"series-basis:{cache_key}"


def basis_record(basis: SeriesBasis) -> Dict[str, Any]:
    """*basis* resolved, as the lineage record and a hold keep it: its chain
    entry as ``publisher``, and who published it where that is another name."""
    record = {
        "publisher": basis.source,
        "price_treatment": basis.treatment.value,
        "tier": basis.tier.value,
        "feed_scope": basis.feed_scope.value,
    }
    if basis.publisher != basis.source:
        record["stated_publisher"] = basis.publisher
    return record


def _basis_from_record(record: Dict[str, Any], cache_key: str) -> SeriesBasis:
    """The basis :func:`basis_record` wrote. Raises for a record this build
    cannot read (a value its protocol does not know, a field missing)."""
    stated = StatedLineage(
        PriceTreatment(record["price_treatment"]), Tier(record["tier"]),
        FeedScope(record["feed_scope"]), record.get("stated_publisher"),
    )
    return SeriesBasis.of(record["publisher"], ref_for_key(cache_key.split(":")[1]), stated)


class Lineage(NamedTuple):
    """A key's generation, and the basis of the last series stored under it."""

    generation: int
    # None: no series was stored under the key (or not by this build).
    last: Optional[SeriesBasis]
    # A record this build cannot read: what it replaces is unknown.
    unknown: bool = False
    # The newest final bars REST gave the generation and the newest live
    # ticks gave it (:data:`ANCHOR_BARS` of each), to tell its history from
    # a corrected one.
    anchor: Optional[List[Dict[str, Any]]] = None
    # The key's write count when read.
    sequence: int = 0
    # The newest bar, forming or final, the generation's readers hold.
    newest: Optional[int] = None
    # The newest bar, forming or final, a REST read gave the generation.
    reached: Optional[int] = None
    # The revision of a series stored under the key that this build cannot
    # read (an earlier build's): the next write starts above it, so no reader
    # of that series keeps its number for another.
    before: Optional[int] = None


# How many of its newest final bars of each kind (REST's, live ticks') a
# generation's anchor keeps: a refill answering a few bars short of the
# newest still meets one to check, and a day of ticks never pushes out the
# history REST gave, which only a REST read can find moved.
ANCHOR_BARS = 5


def _anchor(bars: List[Dict[str, Any]], watermark, live: bool) -> List[Dict[str, Any]]:
    """The newest final bars of a series (before its *watermark*), oldest
    first, marked *live* when ticks gave them."""
    final = [b for b in bars if _bar_time(b) and watermark and _bar_time(b) < watermark]
    return [
        {"time": _bar_time(b), "open": b.get("open"), "close": b.get("close"), **({"live": True} if live else {})}
        for b in final[-ANCHOR_BARS:]
    ]


async def read_series(cache, cache_key: str) -> Tuple[Any, Lineage]:
    """The value stored under *cache_key* and its :class:`Lineage`, read in
    one round trip, so a write landing between them cannot pair one series
    with another's generation; a cache that cannot answer reads as neither."""
    try:
        raw, *lineage = await cache.mget([cache_key, *_lineage_keys(cache_key)])
    except Exception:
        return None, Lineage(0, None)
    return raw, _lineage(cache_key, *lineage)._replace(before=_earlier_revision(raw))


def _earlier_revision(raw: Any) -> Optional[int]:
    """The revision of *raw*, a stored series this build reads as a miss;
    None for a series it reads, none at all, or no usable revision."""
    if not isinstance(raw, dict) or _parse_envelope(raw) is not None:
        return None
    header = raw.get("header")
    revision = header.get("revision") if isinstance(header, dict) else raw.get("revision")
    if isinstance(revision, int) and not isinstance(revision, bool) and 0 <= revision < 10**15:
        return revision
    return None


async def read_lineage(cache, cache_key: str) -> Lineage:
    """*cache_key*'s :class:`Lineage`; a cache that cannot answer reads as none."""
    try:
        lineage = await cache.mget(list(_lineage_keys(cache_key)))
    except Exception:
        return Lineage(0, None)
    return _lineage(cache_key, *lineage)


def _lineage_keys(cache_key: str) -> Tuple[str, str, str]:
    return generation_key(cache_key), sequence_key(cache_key), lineage_key(cache_key)


def _count(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _lineage(cache_key: str, generation: Any, sequence: Any, record: Any) -> Lineage:
    generation, sequence = _count(generation), _count(sequence)
    if record is None:
        return Lineage(generation, None, sequence=sequence)
    try:
        last = _basis_from_record(record, cache_key)
        anchor = record.get("anchor")
        return Lineage(
            generation, last, anchor=anchor if isinstance(anchor, list) and anchor else None,
            sequence=sequence,
            newest=record.get("newest"), reached=record.get("reached"),
        )
    except (AttributeError, KeyError, TypeError, ValueError, IndexError):
        return Lineage(generation, None, unknown=True, sequence=sequence)


class Act(Enum):
    """What a writer does with the bars it brought."""

    # Leave the stored series as it is (a sync fill restamps it).
    KEEP = "keep"
    # Merge the bars onto the stored series: same generation.
    SPLICE = "splice"
    # Write the merged series: same generation.
    REPLACE = "replace"
    # Write the merged series under a new generation.
    REBUILD = "rebuild"
    # A delta that may not be spliced: fetch the series whole.
    REFETCH = "refetch"
    # Write nothing: live ticks the series does not take.
    REFUSE = "refuse"


class Why(Enum):
    """The rule behind a decision other than a plain splice or replace."""

    SHORTER = "reached less far back than the cached series"
    OTHER_BASIS = "ended before the cached series' tail, on a basis it does not continue"
    HISTORY_MOVED = "disagrees with final history"
    UNCHECKED = "ends before the final bars its readers hold, meeting none of them"
    BASIS_MOVED = "states another basis"
    NOT_COMPARABLE = "does not compare with the series it replaces"
    FORMING_DROPPED = "is end of day without a bar its readers hold"
    UNKNOWN_LAST = "replaces a series this build cannot read the basis of"
    TICKS_REFUSED = "a series live ticks do not compare with"


class Kind(Enum):
    """Which writer brought the bars."""

    # A sync fetch for a requested window.
    FILL = "fill"
    # A whole refetch on the refresh paths (the chain head back, a truncated
    # or re-routed series, a delta that could not be spliced), or the REST
    # base under live ticks.
    REFILL = "refill"
    # A delta from the stored series' watermark.
    DELTA = "delta"
    # Live ticks from the WebSocket feed.
    TICKS = "ticks"


class Decision(NamedTuple):
    act: Act
    why: Optional[Why] = None
    # What the written series states (:func:`merged_statement`); for a
    # decision that writes nothing, None.
    stated: Optional[StatedLineage] = None

    @property
    def writes(self) -> bool:
        return self.act in (Act.SPLICE, Act.REPLACE, Act.REBUILD)


def decide(
    kind: Kind,
    stored: Optional[Dict[str, Any]],
    lineage: Lineage,
    bars: List[Dict[str, Any]],
    fill: SeriesBasis,
    series: List[Dict[str, Any]],
    *,
    from_date: Optional[str] = None,
    to_tail: bool = True,
    head: Optional[str] = None,
    history_moved: bool = False,
) -> Decision:
    """What *bars*, on the resolved basis *fill*, do to the series *stored*
    under a key whose :class:`Lineage` is *lineage*; *series* is what the
    writer's merge built from them over it. A FILL asked from *from_date*
    (None: the provider's default start), for a window reaching the stored
    series' tail unless *to_tail* is False (its end falls before the tail's
    trading date), with *head* the chain's head.

    ``H`` is the stored series' basis, ``L`` the last one recorded for the
    key when no series is stored. "Compares" is :meth:`SeriesBasis.compares`
    on resolved bases; "continues" adds that no end-of-day series takes over
    a live one (:meth:`SeriesBasis.continues`).

    ======  =========================================================  ========================
    Kind    Case                                                       Act
    ======  =========================================================  ========================
    TICKS   ``H`` (``L`` when no series is stored) end of day, or the   REFUSE (TICKS_REFUSED)
            ticks do not compare with it
    any     no stored series; no ``L``, or *fill* compares with ``L``  REPLACE
    any     no stored series; *fill* does not compare with ``L``       REBUILD (NOT_COMPARABLE)
    any     no stored series; ``L`` unreadable                         REBUILD (UNKNOWN_LAST)
    any     no stored series; the bars move the newest final bar the   REBUILD (HISTORY_MOVED)
            generation's readers saw (its anchor)
    FILL,   no stored series; the bars end before the anchor's newest  REBUILD (UNCHECKED)
    REFILL, bar and meet none of its bars, so nothing checks their
    DELTA   history against the one its readers hold
    any     no stored series; end of day without the newest bar        REBUILD (FORMING_DROPPED)
            ``L``'s readers hold
    TICKS   otherwise                                                  SPLICE
    DELTA   no bars                                                    SPLICE (states ``H``)
    DELTA   final history (or the anchor) disagrees and *fill*         REFETCH (HISTORY_MOVED)
            compares with ``H``
    DELTA   *fill* does not continue ``H``                             REFETCH (BASIS_MOVED)
    DELTA   otherwise                                                  SPLICE
    FILL    a window whose end falls before ``H``'s tail, on a basis   KEEP (OTHER_BASIS)
            that does not continue ``H``; or a page from ``H``'s own
            publisher, from an explicit start, ending before ``H``'s
            tail on bars that do not compare with ``H``'s
    FILL    reaches less far back and nothing newer, unless the chain  KEEP (SHORTER)
            head answers for a stand-in's series or ``H``'s own
            publisher moved its history or its basis
    FILL,   final history (or the anchor) disagrees, or the history    REBUILD (HISTORY_MOVED)
    REFILL  moved before the refetch
    FILL,   *fill* does not compare with ``H``                         REBUILD (NOT_COMPARABLE)
    REFILL
    FILL,   end of day, dropping a cached bar a reader may hold: the    REBUILD (FORMING_DROPPED)
    REFILL  generation's newest, or any inside the new span
    FILL,   otherwise                                                  REPLACE
    REFILL
    ======  =========================================================  ========================

    A REFETCH on BASIS_MOVED may be held off for the series' generation
    (:func:`hold_record`); its whole refetch is decided again as a REFILL.

    What only a REST read settles is kept until one does. The anchor holds
    the newest final bars REST gave the generation and those live ticks gave
    it, apart, so ticks never push out the history REST gave
    (:func:`write_series`); every bar of an end-of-day series is final, its
    newest too, so a live series over it moves the revision only when it
    moves that bar past the history check's tolerance. Ticks land on no bar
    the generation's readers hold as final (``final_after``). A hole a
    backfill left by dropping ticks stays marked until the series holds
    fetched bars spanning it (``hole_left``). A backfill keeps a cached
    tail only past the newest bar any REST read gave the generation
    (``reached``), and a tail it keeps speaks for the series in the tier and
    treatment it resolved to on its own publisher; a series never reads
    fresher than the part holding its newest bar (:func:`merged_statement`).
    """
    held_bars = (stored or {}).get("bars") or []
    held = stored_basis(stored) if held_bars else None
    anchor = lineage.anchor
    # The bars disagree with the generation's newest final bar as its readers
    # saw it, which the stored series may no longer hold (ticks alone, or
    # nothing after the data key lapsed).
    rewrites = bool(anchor) and kind is not Kind.TICKS and splice_is_discontinuous(
        anchor, bars, anchor[-1]["time"] + 1,
    )
    if kind is Kind.TICKS:
        # Across a lapse of the data key the series the key held still
        # decides, so its row holds whether or not it is stored.
        last = held or lineage.last
        if last is not None and (last.tier is Tier.EOD or not fill.compares(last)):
            return Decision(Act.REFUSE, Why.TICKS_REFUSED)
    if held is None:
        if lineage.unknown:
            return _writes(Act.REBUILD, Why.UNKNOWN_LAST, stored, bars, series, fill)
        if lineage.last is not None and not fill.compares(lineage.last):
            return _writes(Act.REBUILD, Why.NOT_COMPARABLE, stored, bars, series, fill)
        if rewrites:
            return _writes(Act.REBUILD, Why.HISTORY_MOVED, stored, bars, series, fill)
        if anchor and bars and kind is not Kind.TICKS and _bar_time(bars[-1]) < anchor[-1]["time"] and not (
            {a["time"] for a in anchor} & {_bar_time(b) for b in bars}
        ):
            return _writes(Act.REBUILD, Why.UNCHECKED, stored, bars, series, fill)
        if (
            lineage.last is not None and lineage.newest and bars and fill.tier is Tier.EOD
            and lineage.newest not in {_bar_time(b) for b in series}
        ):
            # As over a stored series: a reader merging deltas never deletes
            # a bar it holds, so only a new generation does.
            return _writes(Act.REBUILD, Why.FORMING_DROPPED, stored, bars, series, fill)
        return _writes(Act.REPLACE, None, stored, bars, series, fill)
    if kind is Kind.TICKS:
        return _writes(Act.SPLICE, None, stored, bars, series, fill)
    if kind is Kind.DELTA:
        if not bars:
            return Decision(Act.SPLICE, None, held.stated)
        moved = rewrites or splice_is_discontinuous(held_bars, bars, _final_edge(stored, held))
        if moved and fill.compares(held):
            return Decision(Act.REFETCH, Why.HISTORY_MOVED)
        if not fill.continues(held):
            return Decision(Act.REFETCH, Why.BASIS_MOVED)
        return _writes(Act.SPLICE, None, stored, bars, series, fill)
    if kind is Kind.FILL:
        keep = _keeps(stored, held, bars, series, fill, from_date, to_tail, head)
        if keep is not None:
            return Decision(Act.KEEP, keep)
    rebuild = Why.HISTORY_MOVED if history_moved or rewrites else _rebuilds(
        stored, held, bars, series, fill, lineage.newest,
    )
    return _writes(Act.REBUILD if rebuild else Act.REPLACE, rebuild, stored, bars, series, fill)


def _writes(
    act: Act, why: Optional[Why], stored, bars, series, fill: SeriesBasis,
) -> Decision:
    return Decision(act, why, merged_statement(stored, bars, series, fill.stated, fill.tier))


def _keeps(
    stored: Dict[str, Any], held: SeriesBasis, bars, series, fill: SeriesBasis,
    from_date: Optional[str], to_tail: bool, head: Optional[str],
) -> Optional[Why]:
    """Why a sync fill leaves the stored series in place; None when it does not.

    A window ending before the series' tail cannot change its basis: only a
    fill reaching the tail can, or a bounded end-of-day page would cut its
    forming tail. Nor can a page of an explicit start from the series' own
    publisher that stops short of its tail on bars that do not compare, or a
    source whose treatment depends on the window asked would swap the live
    series per page; an end-of-day answer that stops short of a forming tail
    it was asked for is a real takeover. A fill
    reaching less far back than the series and holding nothing newer (a
    start past the head's lookback cap, answered by a shorter stand-in or by
    nothing) keeps it, unless the chain *head* answers for a series a stand-in
    filled, or the series' own publisher moved its final history (a split
    re-adjusted) or answers on a basis the series does not continue, as a
    delta on one is never spliced either. Such a fill replaces the series
    whole, at its own window: the wider history cached is on the basis it
    left, so it is not kept.
    """
    held_bars = stored["bars"]
    if bars and not to_tail and not fill.continues(held):
        return Why.OTHER_BASIS
    if (
        from_date is not None and bars and fill.source == held.source
        and not fill.prices_like(held) and _bar_time(bars[-1]) < _bar_time(held_bars[-1])
    ):
        return Why.OTHER_BASIS
    if series and (
        _bar_time(series[0]) <= _bar_time(held_bars[0])
        or _bar_time(series[-1]) > _bar_time(held_bars[-1])
    ):
        return None
    if bars and head and fill.source == head != held.source:
        return None
    if fill.source == held.source and (
        (bars and not fill.continues(held))
        or splice_is_discontinuous(held_bars, bars, _final_edge(stored, held))
    ):
        return None
    return Why.SHORTER


def _rebuilds(
    stored: Dict[str, Any], held: SeriesBasis, bars, series, fill: SeriesBasis,
    held_newest: Optional[int] = None,
) -> Optional[Why]:
    """Why *series*, built from *bars* on *fill* over the stored series on
    *held*, is a new generation; None when it is the same one.

    A fill disagreeing with the series' final history (a split re-adjusted
    overnight arrives through the next full fetch) is, or a reader would
    merge the new tail onto history on the old basis; so is one whose bars do
    not compare with the cached ones; and so is an end-of-day one that no
    longer holds a cached bar a reader may hold: the newest any reader of the
    generation holds (*held_newest*, which a lagging live refill may since
    have dropped), or any inside the new span. A reader merging deltas never
    deletes a bar, and no live tick brings one back to an end-of-day series,
    so only a new generation takes it off. A live series that does not hold
    the newest gets it back from the next delta or tick.
    """
    if not bars:
        return None
    cached = stored["bars"]
    if splice_is_discontinuous(cached, bars, _final_edge(stored, held)):
        return Why.HISTORY_MOVED
    if not fill.compares(held):
        return Why.NOT_COMPARABLE
    if fill.tier is Tier.EOD and series:
        kept = {_bar_time(b) for b in series}
        first = min(kept)
        newest = max(_bar_time(cached[-1]), held_newest or 0)
        if newest not in kept or any(
            _bar_time(b) >= first and _bar_time(b) not in kept for b in cached
        ):
            return Why.FORMING_DROPPED
    return None


def final_after(lineage: Lineage) -> int:
    """The time after which no bar is final to the readers of *lineage*'s
    generation: the newest they hold is at most forming, and every bar in
    the anchor is final."""
    return max([(lineage.newest or 1) - 1, *(a["time"] for a in lineage.anchor or ())])


def _final_edge(stored: Dict[str, Any], held: SeriesBasis):
    """The time from which *stored*, on *held*, holds no final bar: its
    watermark (the forming bar's), or past it for an end-of-day series,
    every bar of which is final."""
    watermark = stored.get("watermark")
    return watermark + 1 if watermark and held.tier is Tier.EOD else watermark


# Tiers, freshest first.
_FRESHNESS = (Tier.REALTIME, Tier.DELAYED_15M, Tier.EOD)


def merged_statement(
    stored: Optional[Dict[str, Any]],
    fetched: List[Dict[str, Any]],
    series: List[Dict[str, Any]],
    stated: Optional[StatedLineage],
    tier: Optional[Tier] = None,
) -> Optional[StatedLineage]:
    """What *series*, built from *fetched* (which stated *stated*, resolving
    to *tier*) and the bars of *stored*, states about itself.

    The one rule for every writer that merges fetched bars with stored ones:
    the part holding the series' newest bar speaks for it, and what that part
    leaves unsaid comes from the other part, but for a tier fresher than its
    own resolves to, or end of day, which bars that do not say so may still
    be forming: a series never reads fresher than its newest bars. A part
    that gave the series no bar says nothing. Parts are told apart by identity: a merge
    (:func:`extend_series`, :func:`_merge_bars`) builds *series* from the
    very bar dicts it was given.
    """
    held = stored_basis(stored)
    held_stated = held.stated if held is not None else None
    if not series:
        return stated
    ours = {id(b) for b in fetched}
    took_fetched = any(id(b) in ours for b in series)
    took_stored = any(id(b) not in ours for b in series)
    if not took_stored:
        return stated
    if not took_fetched:
        return held_stated
    fetched_newest = id(series[-1]) in ours
    newest, other = (stated, held_stated) if fetched_newest else (held_stated, stated)
    own = tier if fetched_newest else held.tier
    if other is not None and other.tier is not None and (
        other.tier is Tier.EOD or (own is not None and _FRESHNESS.index(other.tier) < _FRESHNESS.index(own))
    ):
        other = other._replace(tier=None)
        other = other if any(other) else None
    if newest is None:
        return other
    return newest.filled_from(other)


def hold_record(generation: int, fill: SeriesBasis) -> Dict[str, Any]:
    """The hold on a series of *generation* off deltas on *fill*: its source
    stated *fill* for a delta's window but the series' basis for the whole."""
    return {"generation": generation, **basis_record(fill)}


Extra = Callable[[int], Iterable[Tuple[str, Any, int]]]


async def write_series(
    cache, cache_key: str, decision: Decision, lineage: Lineage,
    build: Callable[[int], Dict[str, Any]], ttl: int, basis: SeriesBasis,
    extra: Optional[Extra] = None, *, fetched: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[Dict[str, Any], Optional[bool]]:
    """Write the series *build* makes for its generation in one script;
    ``(envelope, written)``, *written* True when it landed, False when another
    write landed since *lineage* was read (the writer decides again on what
    is stored, and never serves *envelope*), None when the cache could not
    take it.

    The envelope is built for the generation the write leaves: the one read,
    or the next for a REBUILD, which the script moves in the same call. The
    data key, the record of *basis* and the *extra* items (the pin, a hold;
    each given that generation) land together or not at all, and the
    generation and record get :func:`lineage_ttl` of *ttl*. *fetched* are
    the bars a REST read gave the series (None: all of them; live ticks
    give none): the anchor keeps the newest final bars of each kind. A bar
    the series keeps is REST's up to the newest bar a REST read gave the
    generation, so a write bringing fewer REST bars than that, or none,
    never relabels what REST gave as ticks.
    """
    # A REBUILD moves the generation by one; over a series an earlier build
    # stored (``before``), every write moves it past that series' revision.
    step = 1 if decision.act is Act.REBUILD else 0
    if lineage.before is not None:
        step = max(step, lineage.before + 1 - lineage.generation)
    rebuild = step > 0
    generation = lineage.generation + step
    envelope = build(generation)
    record = basis_record(basis)
    # The anchor: the newest final bars readers of the generation saw, REST's
    # and live ticks' apart, so ticks never push out the history REST gave.
    # Every bar of an end-of-day series is final, its newest too.
    records = envelope.get("records") or []
    if fetched is None:
        reached = _bar_time(records[-1]) if records else 0
    else:
        reached = _bar_time(fetched[-1]) if fetched else 0
    held = 0 if rebuild else lineage.reached or 0
    # A bar kept from an earlier REST read is REST's; the one REST gave last
    # may have been forming, and is REST's only when this read gave it.
    rest = records if fetched is None else [
        r for r in records if _bar_time(r) <= reached or _bar_time(r) < held
    ]
    live = [] if fetched is None else [r for r in records if not (
        _bar_time(r) <= reached or _bar_time(r) < held
    )]
    watermark = (envelope.get("header") or {}).get("watermark")
    if watermark and basis.tier is Tier.EOD:
        watermark += 1
    anchor = {a["time"]: a for a in ([] if rebuild else lineage.anchor or [])}
    anchor.update((a["time"], a) for a in _anchor(live, watermark, True) + _anchor(rest, watermark, False))
    ordered = [anchor[t] for t in sorted(anchor)]
    ordered = [a for a in ordered if not a.get("live")][-ANCHOR_BARS:] + [
        a for a in ordered if a.get("live")
    ][-ANCHOR_BARS:]
    if ordered:
        record["anchor"] = sorted(ordered, key=lambda a: a["time"])
    # The newest bar, forming or final, any reader of the generation holds:
    # a reader never deletes one, so a write that ends before it keeps it.
    newest = max(
        _bar_time(records[-1]) if records else 0, 0 if rebuild else lineage.newest or 0,
    )
    if newest:
        record["newest"] = newest
    reached = max(reached, 0 if rebuild else lineage.reached or 0)
    if reached:
        record["reached"] = reached
    kept = lineage_ttl(ttl)
    items = [
        (cache_key, envelope, ttl),
        (lineage_key(cache_key), record, kept),
        *(extra(generation) if extra else ()),
    ]
    try:
        written = await cache.write_at_counters(
            items, counters=_fence(cache_key, lineage, step), ttl=kept,
        )
    except Exception:
        logger.debug("series write failed for %s", cache_key, exc_info=True)
        written = None
    return envelope, written


def _fence(cache_key: str, lineage: Lineage, step: int) -> List[Tuple[str, int, int]]:
    """What a write checks and moves: the generation it read (moved by
    *step* when it starts a new one) and the key's write count (by one)."""
    return [
        (generation_key(cache_key), lineage.generation, step),
        (sequence_key(cache_key), lineage.sequence, 1),
    ]


async def restamp_series(
    cache, cache_key: str, kept: Dict[str, Any], ttl: int, lineage: Lineage,
) -> Optional[bool]:
    """Rewrite the stored series *kept* (restamped) only while no other write
    landed since *lineage* was read, renewing the generation and record to
    outlive it; *written* as :func:`write_series` reports it. A restamp never
    brings back a series another write replaced."""
    try:
        return await cache.write_at_counters(
            [(cache_key, kept, ttl)], counters=_fence(cache_key, lineage, 0),
            ttl=lineage_ttl(ttl), renew=(lineage_key(cache_key),),
        )
    except Exception:
        logger.debug("series restamp failed for %s", cache_key, exc_info=True)
        return None
