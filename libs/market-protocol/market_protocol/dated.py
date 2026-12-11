"""Dated records: corporate actions.

Each answer is a header and a list of records, like :class:`~market_protocol.models.Series`,
and ``to_wire()`` is its wire form. Dates are ISO ``YYYY-MM-DD`` trade dates
on the instrument's exchange calendar, the date its daily bar for that session
is stamped with; ``asof`` is Unix milliseconds UTC, as on
:class:`~market_protocol.models.SeriesHeader`. Records come in no promised
order. A reader ignores a field it does not know, and the optional fields are
left off the wire while null. Instrument keys are carried as sent, unchecked
against this pin's venues, as on every other model.

Every model here is an immutable value: an answer is checked whole when it is
built, so no later edit can leave it inconsistent. Build a changed one anew.

Building and reading differ. A reader tolerates an enum value from a newer
publisher where this module says so, and every other enum is closed:

- a record or coverage entry whose kind this pin does not know is skipped,
  so a newer publisher's kind reads as not supplied.

Only ``model_validate`` and ``model_validate_json`` on a model of this module
read. Every other way in builds: the constructor, ``model_validate_strings``,
a ``TypeAdapter``, and a model of the caller's own that holds one of these as
a field. A build is code, where every value passed is meant, so it refuses
such a value instead of dropping or blanking it.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any, Self, TypeVar

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    ValidationInfo,
    field_validator,
    model_validator,
)

from .enums import CorporateActionKind, DividendType
from .models import SCHEMA_VERSION, IsoDate, _added_field
from .symbology import MINOR_UNIT_PLACES

_KINDS = frozenset(CorporateActionKind)
# The validation context key model_validate and model_validate_json set,
# telling an answer read from one built in code.
_READ = "market_protocol.read"


def _reading(info: ValidationInfo) -> bool:
    """Whether the model is being read (``model_validate``, ``model_validate_json``) rather than built."""
    return isinstance(info.context, Mapping) and info.context.get(_READ) is True


def _skipped(kind: object, info: ValidationInfo) -> bool:
    """Whether a record or coverage entry of *kind* is skipped on read.

    Only a string kind this pin lacks, read rather than built. A missing or
    malformed kind is a broken record and fails, and so does a spelling of a
    known kind (``CASH_DIV``, `` split``), which skipping would drop while
    the coverage still claimed that kind complete.
    """
    if not isinstance(kind, str) or kind in _KINDS:
        return False
    if kind.strip().lower().replace("-", "_") in _KINDS:
        raise ValueError(f"kind {kind!r} is a misspelling of a known kind; kinds are lower case")
    return _reading(info)


_K = TypeVar("_K")
_V = TypeVar("_V")


class _FrozenMap(Mapping[_K, _V]):
    """A mapping no one can change once built: what a dated model holds where
    a field is a mapping, so a validated answer stays the answer it was.

    It reads as any ``Mapping`` (lookups, iteration, ``items()``), equals a
    dict of the same items, and hashes by its items. It has no method that
    changes it, and item assignment and deletion raise ``TypeError``. Build a
    changed one from a dict. Private: a field holding one is typed, and
    promised, as a ``Mapping`` only.
    """

    __slots__ = ("_items",)

    def __init__(self, items: Mapping[_K, _V] | None = None) -> None:
        self._items: dict[_K, _V] = dict(items or {})

    def __getitem__(self, key: _K) -> _V:
        return self._items[key]

    def __iter__(self) -> Iterator[_K]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __hash__(self) -> int:
        return hash(frozenset(self._items.items()))

    def __repr__(self) -> str:
        return f"_FrozenMap({self._items!r})"

    def __reduce__(self) -> tuple[Any, ...]:
        return (_FrozenMap, (self._items,))


def _frozen(key: Any, value: Any) -> Any:
    """The type of a mapping field of a dated model: validated as a dict of
    *key* to *value* is, held as a ``_FrozenMap``, and written, schema
    included, as that dict."""
    return Annotated[
        Mapping[key, value],  # type: ignore[valid-type]
        AfterValidator(_FrozenMap),
        # Written as the dict it was read from, so the wire is unchanged.
        PlainSerializer(dict, return_type=dict[key, value]),  # type: ignore[valid-type]
    ]


class _Value(BaseModel):
    model_config = ConfigDict(frozen=True)

    @classmethod
    def model_validate(cls, obj: Any, *, context: Any = None, **kwargs: Any) -> Self:
        return super().model_validate(obj, context={**(context or {}), _READ: True}, **kwargs)

    @classmethod
    def model_validate_json(cls, json_data: str | bytes | bytearray, *, context: Any = None, **kwargs: Any) -> Self:
        return super().model_validate_json(json_data, context={**(context or {}), _READ: True}, **kwargs)


class CorporateAction(_Value):
    """One corporate action on one instrument, dated by its ex-date.

    ``ex_date`` is the first session the price trades without the entitlement.
    ``value`` depends on ``kind``:

    - ``cash_div``: gross cash per share, before any withholding, in major
      units (pounds, not pence) of ``currency``.
    - ``split``: new shares per old share. 4-for-1 is 4.0, a 1-for-8
      consolidation 0.125, and a bonus issue or stock dividend of b new shares
      for every a held (a + b) / a.
    - ``rights``: the issue's price adjustment factor, in (0, 1]: the
      theoretical ex-rights price over the last cum-rights close.

    A ``split`` or ``rights`` value of exactly 1 is allowed: an event that
    moves no price, such as a rights issue priced at the last close.
    ``div_type`` null means the publisher does not say whether the dividend
    is regular. That ``ex_date`` is a session of the instrument's exchange is
    the producer's duty; nothing here checks it against a calendar.

    On a bar series of the same instrument, a factor on the ex-date is the
    previous session's times: a split's ``value``, for ``split_factor`` and
    ``adj_factor`` alike; ``1 / value`` of rights, for ``adj_factor`` only;
    and for a cash dividend whatever the publisher's method makes it, for
    ``adj_factor`` only. Two events on one ex-date multiply.

    ``currency`` is set on a cash dividend only, and null there means the
    instrument's ``InstrumentRef.price_currency``, the currency its bars are
    in. It is always a major unit, never pence or another minor unit (a
    known one is refused). A producer sets it whenever the cash is in any
    other currency, and
    whenever it cannot name the instrument's price currency (a listing on a
    venue the registry does not know). A set currency may equal the price
    currency, so a reader compares the two rather than assuming a conversion.

    A dividend declared in one currency and paid in another, or one the
    source lists in several currencies, is still one event and one record.
    Its ``value`` is the amount in the instrument's price currency where the
    source gives one, else the amount in USD, else the declared amount, and
    ``currency`` names which. The producer never converts an amount itself,
    so a reader knows the rate it books at: one that needs the price
    currency converts at the rate of ``payment_date``, the day the holder
    receives the cash, or of ``ex_date`` where that is null.

    No announcement date is carried: no source has one for every market, so
    a consumer cannot tell when an event became known and does not guess.
    ``payment_date`` is not checked against ``ex_date``: some venues put the
    ex-date after payment for a large distribution.
    """

    model_config = ConfigDict(allow_inf_nan=False)

    instrument_key: str
    ex_date: IsoDate
    kind: CorporateActionKind
    # Every kind's value multiplies or is a positive amount, so zero, a
    # negative or a non-finite one is never data.
    value: float = Field(gt=0)
    div_type: DividendType | None = _added_field()
    currency: str | None = _added_field(pattern=r"^[A-Z]{3}$")
    payment_date: IsoDate | None = _added_field()
    # The publisher's stable id for the event, so two fetches reconcile an
    # event whose date or value was corrected between them. Never empty.
    event_id: str | None = _added_field(min_length=1)
    # The publisher's free label for where the event came from.
    source: str | None = _added_field()
    # Free text, set when ex_date was inferred rather than reported, for
    # example dated by the price move because the source gave the effective date.
    date_note: str | None = _added_field()

    @field_validator("currency")
    @classmethod
    def _major_unit(cls, value: str | None) -> str | None:
        # The same unit as the served prices, which are never in pence.
        if value in MINOR_UNIT_PLACES:
            raise ValueError(f"currency {value!r} is a minor unit; give value in its major unit")
        return value

    @model_validator(mode="after")
    def _by_kind(self) -> Self:
        if self.kind is CorporateActionKind.RIGHTS and self.value > 1:
            raise ValueError(f"a rights factor is in (0, 1], not {self.value}")
        if self.kind is not CorporateActionKind.CASH_DIV:
            for name in ("div_type", "currency"):
                if getattr(self, name) is not None:
                    raise ValueError(f"{name} belongs to a cash_div, not a {self.kind.value}")
        return self


class ActionGap(_Value):
    """The ex-dates from ``since`` through ``through``, both inclusive, inside
    a kind's coverage on which the publisher does not vouch that every event
    is listed."""

    since: IsoDate
    through: IsoDate

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.since > self.through:
            raise ValueError(f"gap since {self.since} is after through {self.through}")
        return self


class ActionCoverage(_Value):
    """The ex-dates from ``since`` through ``through``, both inclusive, over
    which a publisher lists every event of one kind for an instrument, less
    its ``gaps``.

    Within ``since`` through ``through`` and outside every gap, an ex-date
    with no record had no event of the kind. Inside a gap an event may be
    missing, though a record whose ex-date lies there is still a valid
    record. Gaps lie inside the stretch, sorted, and neither overlap nor
    touch: a publisher merges adjacent ones. An uncertainty open at either
    end moves ``since`` or ``through`` instead. No gaps is left off the wire,
    so such an answer writes the bytes it did before the field existed.

    ``through`` is no later than the UTC calendar date of the header's
    ``asof``, which the header checks: a publisher cannot vouch for events not
    yet announced. A record with a later ex-date may still be served; it is
    just not promised complete.
    """

    since: IsoDate
    through: IsoDate
    gaps: tuple[ActionGap, ...] | None = _added_field()

    @field_validator("gaps")
    @classmethod
    def _none_when_empty(cls, value: tuple[ActionGap, ...] | None) -> tuple[ActionGap, ...] | None:
        # Empty and absent say the same, so both leave the field off the wire.
        return value or None

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.since > self.through:
            raise ValueError(f"since {self.since} is after through {self.through}")
        previous: ActionGap | None = None
        for gap in self.gaps or ():
            if not self.since <= gap.since <= gap.through <= self.through:
                raise ValueError(f"gap {gap.since}..{gap.through} is not within {self.since}..{self.through}")
            if previous is not None and date.fromisoformat(gap.since) <= date.fromisoformat(
                previous.through
            ) + timedelta(days=1):
                raise ValueError(
                    f"gap {gap.since}..{gap.through} is not after {previous.since}..{previous.through} "
                    "with a day between: gaps are sorted and merged"
                )
            previous = gap
        return self


class CorporateActionsHeader(_Value):
    """Lineage and coverage of an answer about one instrument's corporate actions."""

    instrument_key: str
    publisher: str
    asof: int
    # Per kind, because one publisher may hold splits from 1980 and dividends
    # only from 2014. A kind absent here is not supplied.
    coverage: _frozen(CorporateActionKind, ActionCoverage)  # type: ignore[valid-type]
    schema_version: int = SCHEMA_VERSION

    @field_validator("coverage", mode="before")
    @classmethod
    def _skip_unknown_kinds(cls, value: object, info: ValidationInfo) -> object:
        if isinstance(value, Mapping):
            return {k: v for k, v in value.items() if not _skipped(k, info)}
        return value

    @model_validator(mode="after")
    def _vouched_by_asof(self) -> Self:
        try:
            day = datetime.fromtimestamp(self.asof / 1000, tz=UTC).date().isoformat()
        except (OverflowError, OSError, ValueError):
            raise ValueError(f"asof {self.asof} is not a time in milliseconds") from None
        for kind, coverage in self.coverage.items():
            if coverage.through > day:
                raise ValueError(f"{kind.value} coverage through {coverage.through} is after the UTC date of asof, {day}")
        return self


class CorporateActions(_Value):
    """One publisher's corporate actions for one instrument.

    Coverage tells "not supplied" from "nothing happened". For each kind in
    ``header.coverage``, the records list every event of that kind with an
    ex-date from ``since`` through ``through``, so a kind with no record in
    that window had no event in it. A kind absent from the coverage is not
    supplied, whatever the records hold, and a reader never takes it as none.
    A record may carry an ex-date outside its kind's window, an older event
    the publisher holds without holding them all, or one announced ahead of
    ``through``, but no absence outside the window promises anything. No
    record has a kind the coverage lacks.

    One record is one event. A publisher lists each event once, so two records
    are two events even when they share an ex-date and a kind (a bonus issue
    and a split on one day are two ``split`` records, and both apply), and a
    reader never drops one as a repeat of the other. ``event_id``, where the
    publisher has one, is unique within the answer and matches the same event
    across two answers. A publisher whose answers may list one event again
    (an overlapping refetch, two sources merged) gives every record an
    ``event_id``, since without one a reader cannot tell a repeat from a
    second event.

    A record or coverage entry of a kind this pin does not know is skipped on
    read (see the module docstring), after its ``instrument_key`` is checked
    like any other record's. A publisher that adds a kind never moves events
    out of an existing kind's coverage into it: a reader that skips the new
    kind would find the old one complete without them.
    """

    header: CorporateActionsHeader
    records: tuple[CorporateAction, ...]

    @model_validator(mode="before")
    @classmethod
    def _skip_unknown_kinds(cls, data: object, info: ValidationInfo) -> object:
        if not isinstance(data, Mapping):
            return data
        records, header = data.get("records"), data.get("header")
        if isinstance(records, str | bytes | Mapping):
            return data
        try:
            iterator = iter(records)
        except TypeError:
            return data
        # Consumed outside the try: an error raised while reading the records is the caller's to see.
        records = list(iterator)
        key = header.get("instrument_key") if isinstance(header, Mapping) else getattr(header, "instrument_key", None)
        kept = []
        for record in records:
            if isinstance(record, Mapping) and _skipped(record.get("kind"), info):
                if record.get("instrument_key") != key:
                    raise ValueError(f"record for {record.get('instrument_key')} in an answer for {key}")
                continue
            kept.append(record)
        return {**data, "records": kept}

    @model_validator(mode="after")
    def _covered_kinds(self) -> Self:
        for record in self.records:
            if record.instrument_key != self.header.instrument_key:
                raise ValueError(
                    f"record for {record.instrument_key} in an answer for {self.header.instrument_key}"
                )
            if record.kind not in self.header.coverage:
                raise ValueError(f"{record.kind.value} record on {record.ex_date} but the kind is not covered")
        seen: set[str] = set()
        repeated: set[str] = set()
        for record in self.records:
            if record.event_id is not None:
                (repeated if record.event_id in seen else seen).add(record.event_id)
        if repeated:
            raise ValueError(f"event_id repeated within one answer: {', '.join(sorted(repeated))}")
        return self

    def to_wire(self) -> dict[str, Any]:
        """The wire form: ``model_dump(by_alias=True, mode="json")``."""
        return self.model_dump(by_alias=True, mode="json")

