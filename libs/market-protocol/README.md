# langalpha-market-protocol

The Common Market Data Protocol (CMDP): one vocabulary for market-data
identity, time, price and freshness that every producer and consumer of
bars, quotes and series can agree on. It is a contract package, so it has no
network code and no provider clients; it only defines what a well-formed
market-data record is and how instruments, venues and routing decisions are
named.

## What it covers

- **Instrument keys and symbology** (`market_protocol.symbology`): the canonical
  `SYMBOL.MIC` key, the routing market of each venue (`market_of`), index
  families, and per-instrument overrides seeded from `instruments.yaml`, which
  ships inside the package. `to_canonical` parses display, legacy and common
  vendor spellings (`600519.SS`, `^GSPC`, `I:SPX`, `EURUSD=X`) and raises
  `InvalidSymbol`, a `ValueError`, on input that cannot be a symbol, including
  path and URL delimiters. Real spellings still carry `&`, `=` and `:`, so a
  symbol is percent-encoded like any other value on its way into a URL. Rendering
  covers the display and legacy API spellings plus the suffix spelling FMP and
  yfinance resolve (`vendor_symbol`); any other vendor's request format
  belongs to that vendor's adapter.
- **Venues and calendars** (`market_protocol.calendars`): exchange calendars
  keyed by calendar id (`InstrumentRef.calendar_id`, not the MIC: XNAS trades
  on the XNYS calendar), session bounds, lunch breaks, early closes, the
  market phase (overnight, pre, regular, lunch, post, closed) at any instant,
  and the next and previous session. US equities trade overnight from 21:00
  New York on the evening before a trade date to its 04:00 pre-market open,
  since the session of 2026-12-07: the evening belongs to the next trade
  date, 20:00 to 21:00 is closed, and a Friday evening has no session. The
  phase says a listing may trade, not that it does: many print nothing
  overnight, and an index is not calculated. `trade_date_of` names the trade
  date a moment or bar stamp belongs to and `trade_date_start_ms` when a
  trade date starts. FX trades on UTC weekdays,
  Monday 00:00 to Saturday 00:00 UTC, so that a session is one trade date of
  the vendors' UTC daily bars; the real market opens about 17:00 New York on
  Sunday and closes at the same hour on Friday, so the phase reads closed for
  Sunday evening and open for late Friday.
- **Bar, quote and series types** (`market_protocol.models`): `OhlcvBar`,
  `Quote`, `Series`, `SeriesHeader`, `Coverage`, `Gap` and `InstrumentRef`, with
  timestamps in Unix milliseconds UTC. A bar is stamped at the open of its
  window, so a daily bar carries 00:00 of its trade date in the instrument's
  time zone (UTC for crypto and FX). `Series.to_wire()` is the wire form; it
  writes field aliases such as `schema`. Non-finite prices are rejected.
- **Dated records** (`market_protocol.dated`): `CorporateActions` and
  `IndexMembership`, each a header and a list of records dated by
  `YYYY-MM-DD` trade dates. Every model is an immutable value, its mappings
  included. See [Corporate actions](#corporate-actions) and
  [Index membership](#index-membership).
- **Series builder** (`market_protocol.series`): `build_series` turns a
  provider's rows into a `Series` sorted by time with one bar per timestamp
  (the last row wins). Rows arrive in the venue's quote unit; pence on XLON
  are scaled to pounds, and the header names the currency the bars are in.
  `adjusted_price` and `raw_price` move a price between treatments with a
  series' adjustment factors (below).
- **Lineage enums** (`market_protocol.enums`): `AssetClass`, `MarketPhase`,
  `TradeStatus`, `PriceTreatment`, `Tier`, `FeedScope`, `CorporateActionKind`,
  `DividendType`, `UnkeyedReason` and the canonical interval schemas. Named phase groups sit
  beside `MarketPhase`: `PRE_OPEN_PHASES` (overnight, pre), `EXTENDED_PHASES`
  and `TRADING_PHASES`.
- **Interval helpers** (`market_protocol.intervals`): canonical bar schemas
  (`ohlcv-1m`) and conversions from the bare (`1m`) and legacy (`1min`)
  spellings.
- **Lag ceilings** (`market_protocol.freshness`): where realtime and delayed
  end for a measured lag, how far ahead of the clock a lag stops being clock
  skew, and `classify_lag` to turn one into a `Tier`.
- **Provider routing ruleset** (`market_protocol.routing`): the schema of a
  generated routing table (which provider serves which
  `market / asset_class / surface / interval` cell), the deterministic ordering
  policy applied to probe measurements, and a loader that migrates older
  ruleset versions and skips a malformed cell rather than the whole file.
  Where the file lives, and how it is generated and merged, is the deploying
  service's concern.

## Usage

```python
from pathlib import Path

import market_protocol
from market_protocol.calendars import get_calendar
from market_protocol.routing import load_ruleset, RoutingTable

ref = market_protocol.to_canonical("600519.SH")      # InstrumentRef, key "600519.XSHG"
phase = get_calendar(ref.calendar_id).phase_at(some_datetime)  # MarketPhase.REGULAR, ...

ruleset = load_ruleset(Path("data_routing.yaml"))     # None when absent or unreadable
if ruleset is not None:
    # None again for a cell the file does not cover: keep the configured order.
    order = RoutingTable(ruleset).order_for(
        "intraday", market="cn", asset_class="equity", interval="ohlcv-1m"
    )
```

## Adjusted prices

A bar can carry cumulative adjustment factors (`adj_factor`, `split_factor`)
and an adjusted series' header the share basis its prices are on
(`price_basis_date`, `basis_factor`); `OhlcvBar` and `SeriesHeader` define
them. Worked example: the last session before a 4-for-1 split closes at
499.23 raw, with `split_factor` 56 that day and 224 from the split on.
Split-adjusted to a basis after the split (`basis_factor` 224), that close
reads `499.23 * 56 / 224 = 124.81`. `adjusted_price(raw, bar, header)` does
that step and `raw_price(price, bar, header)` the reverse, both on the
header's basis; each returns `None` when a factor it needs is missing. A raw
series carries no basis, so on one the ratio of two bars' factors moves a
price between their dates.

## Corporate actions

`CorporateActions` holds one publisher's cash dividends, splits and rights
issues for one instrument. A record is one event, dated by its ex-date, so
two events on one ex-date are two records. A split record stands for every
share-count event, consolidations and bonus issues included. A rights
record's value is its price adjustment factor, in (0, 1], and a split or
rights value of exactly 1 is allowed. A cash dividend listed in several
currencies is still one record, in the instrument's price currency where the
source gives one, else in USD, always in a major unit. An `event_id`, where
given, is non-empty and unique within an answer.

The header states, per kind, the ex-dates over which the publisher lists
every event, through no later than the UTC date of its `asof`. That is how a
reader tells an empty answer from one that was not supplied: a kind absent
from the coverage is not supplied, and a record of such a kind is refused. A
kind's coverage may list `gaps`, ex-date ranges inside it on which the
publisher does not vouch that every event is listed. Outside every gap an
empty answer is the truth. Inside one an event may be missing, and a record
whose ex-date lies there is still a valid record.

A reader skips a record or a coverage entry whose kind it does not know, so
a newer publisher's kind reads as not supplied. This holds on read only;
[Compatibility](#compatibility) names the entry points that read. A
misspelling of a known kind (`CASH_DIV`) is refused on read too.

The producer owes the rest. An ex-date is a session of the instrument's
exchange. An uncertainty bounded inside a kind's coverage is listed as a gap,
sorted and merged with its neighbours, and `since` or `through` move only for
one open at that end. A dividend's amount is never converted. A new kind
never takes events out of an existing kind's coverage, or a reader that
skips it would miss them.

## Index membership

`IndexMembership` holds one publisher's membership of one index over a range
of trade dates. A record is a span, one unbroken stretch of one instrument's
membership: `in_date` is its first session as a member and `out_date` the
first session no longer one, null while it still is. An answer lists every
instrument that was a member at any time in the range, the ones that left
included, so a backtest is not limited to the survivors. A span is whole,
not cut to the range, and one member's spans never overlap.

A member the publisher cannot name by an instrument key is listed in
`unkeyed` rather than dropped, which would make the answer's universe
silently smaller. That is a code with no listing the publisher knows, one
whose listings over time it cannot tell apart, or one with no key spelling.
Each entry is `{code, in_date, out_date, reason}`: the publisher's own code,
dates half-open as a span's, and a reason of `no_listing`, `ambiguous` or
`no_spelling`. The records and the entries together are every member. A
consumer can count the entries per date, warn with their codes, or refuse
the answer when it needs every member keyed.

The header names the first and last snapshot the publisher holds and every
stretch between them that had no snapshot of its own (`carried`), over the
index's whole history whatever range is asked. Nothing is known before the
first snapshot, so an `in_date` on it means a member at least since then,
and a null `out_date` means a member at the last snapshot and says nothing
after it. A change inside a carried stretch shows first on the snapshot
after it, so a date on the session after one may be late by up to the
stretch's length.

A reader takes an answer without `unkeyed` as having none. On read, an entry
whose reason this pin does not know is kept and its reason read as null,
since dropping it would hide a member. Built in code, an entry names its
reason.

The producer owes the order and the bounds, and the model refuses an answer
that breaks them. `unkeyed` is always written, as `[]` when there are none,
sorted by code, then `in_date`, and one code's entries never overlap. Every
span and entry starts inside the snapshots, ends no later than the last one,
and meets the answer's range.

## Trade status

A bar can say whether its instrument could trade in the session
(`trade_status`); `Series` states what a series that carries it promises.
Where a venue's own flag starts partway through a key's history, the header's
`trade_status_from` names the first date it holds; bars before it carry none,
and `build_series` leaves a status off them. A bar is placed against that date
by its trade date on the instrument's calendar (`trade_date_of`), not by its
local date, so an overnight session's bars belong to the next trade date. The
promise of a bar for every session runs from that date or the first bar
served, whichever is later, through the last bar served, and a session inside
a gap the header's coverage lists is stated missing, not promised. The promise
is per answer: an answer whose statuses could not be kept carries neither
them nor the date, and a reader merging answers of one key treats that
answer's bars as carrying no status.

## Installing

The distribution is `langalpha-market-protocol` and the import name is
`market_protocol`. It is not published to a package index; it installs from a
subdirectory of the LangAlpha repository. Declare it as a direct reference in
`dependencies`, which uv and pip both read:

```toml
[project]
dependencies = [
    "langalpha-market-protocol @ git+https://github.com/ginlix-ai/LangAlpha@<commit>#subdirectory=libs/market-protocol",
]
```

A bare `langalpha-market-protocol` with the location only in
`[tool.uv.sources]` works under `uv sync`, but an installer that ignores those
sources (pip, `uv --no-sources`, a built wheel's metadata) looks the name up on
the package index instead.

Pin the full 40-character SHA of a commit on `main`. A commit that exists
only on a feature branch can disappear when that branch is rebased or deleted.

- **hatchling** refuses a direct reference unless the consumer's own
  `pyproject.toml` allows one; setuptools and uv's own build backend accept it
  as is:

  ```toml
  [tool.hatch.metadata]
  allow-direct-references = true
  ```

- **git** has to be on the path wherever the dependency is resolved or
  installed, a Docker build stage included; a slim Python image has none. An
  uncached fetch clones the repository's whole history, so an image build
  without a persistent uv cache pays for that clone every time.

## Compatibility

The package is a contract, so services that exchange its values have to agree
on what they mean.

- **Pin the same revision on both sides of a key exchange.** An instrument key
  depends on the seed table as well as the code. A seed row that moves an
  existing symbol to another venue changes that symbol's key, which makes it a
  breaking change even though no code changed.
- **A calendar's answers are part of the contract.** Services that exchange
  trade dates or compare phases move their pins together when a revision
  changes what a calendar answers. The US overnight session is one: from it
  on, XNYS answers `overnight` between 21:00 and 04:00 New York and its trade
  date turns at 21:00, where an older pin answers closed and turns at 04:00.
- **An unseeded symbol keeps the venue it is spelled with.** `SBUX` resolves to
  the US default venue (`SBUX.XNYS`) while `SBUX.XNAS` stays on XNAS, so one
  listing can carry two keys. Seed a symbol that producers may spell
  differently.
- **Parse a key from another service with `from_instrument_key`.**
  `to_canonical` reads an unknown last segment as part of the symbol, so a key
  minted on a venue that a newer pin added (`430047.BJSE` on a pin without
  BJSE) would resolve to a different key on the US calendar. `from_instrument_key`
  raises `ValueError` for it instead, which a service can answer with a 400.
- **Only `instrument_key` round-trips.** `to_canonical(ref.instrument_key)`
  returns the same instrument. A display spelling of a crypto or FX pair
  (`BTC-USD`, `EUR-USD`) parses back only with the `asset_class` hint, and the
  key carries no asset class: an unseeded fund reparses from its key as an
  equity. Send the asset class alongside the key when the reader needs it.
- **Enums are closed.** A reader rejects a value it does not know, so every
  reader's pin has to move before any producer emits a new value. Two enums
  are open on read, each under its own policy, so a producer can add a value
  without waiting for readers: a corporate action of an unknown
  `CorporateActionKind` is skipped (see [Corporate actions](#corporate-actions)),
  and an unkeyed member with an unknown `UnkeyedReason` is kept with a null
  reason (see [Index membership](#index-membership)). Only `model_validate` and
  `model_validate_json` on a dated model read that way. The constructor,
  `model_validate_strings`, a `TypeAdapter` and a model of your own that
  holds an answer as a field all build, and refuse an unknown value.
- **Fields are additive.** A reader ignores a field it does not know, so a
  new optional field needs no `SCHEMA_VERSION` bump. A field added since the
  first version is left off the wire while null (`_added_field` in
  `models.py`). A field can still change what a producer sends besides
  itself: a producer that starts supplying `trade_status` also starts sending
  a bar for each suspended session, which a reader that ignores the field
  shows as a session with no trades, so it adopts the field only once its
  readers are ready for those bars. Likewise a reader written before
  `trade_status_from` sees statuses on only some bars of a series that sets
  it, which breaks the every-bar promise it was written for, so a producer
  sets the date only for readers that know it.
- **Versions.** `models.SCHEMA_VERSION` versions the wire models and
  `routing.RULESET_VERSION` the routing file. `load_ruleset` reads the current
  version, migrates the older ones it knows, and returns `None` for anything
  else; a writer passes `strict=True` to get `ValueError` instead, for any file
  that is present but unusable. A new field in the routing file bumps
  `RULESET_VERSION`: a reader ignores fields it does not know, so an older
  writer would otherwise drop the field when it rewrites the file.

## Requirements

Python 3.11 or newer; `pydantic` 2.12 or newer, `pyyaml`, `pandas` and
`exchange-calendars` 4. The suite runs against the locked versions and against
the lowest versions `pyproject.toml` allows.

## Development

The package has its own environment and suite:

```bash
cd libs/market-protocol
uv run pytest
```

`make test-market-protocol` at the repository root does the same. Lint runs
with the repository's Ruff settings, through `make lint` at the root.
