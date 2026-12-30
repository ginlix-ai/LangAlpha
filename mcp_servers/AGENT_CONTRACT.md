# Agent-Facing Market-Data Contract

The prompt and generated Python wrappers share each tool's input schema.
The four LangAlpha and four Yahoo market-data servers use [compact discovery](../plugins/README.md#compact-tool-discovery).
Their signatures show defaults and collection types. Declare canonical choices
with `enum` from the same constants used for validation. For `get_asset_data`,
`interval` uses `x-enum-by` to narrow the stock intervals for other asset
classes. Open series names use `examples` so additional series remain valid.
Use `record_sections(...)` for named lists in `data`, `OBJECT` for a single
record and `RECORDS` for a list. The compact listing derives shape hints
from `outputSchema`. Keep section names in sync with the actual returned keys.
The generated docs carry the full docstring, including output fields, units
and provider rules.

A returned MCP error stays available to Python. The sandbox prints a short
notice on stderr once per server, tool and error code in each Python process,
up to five distinct notices and one suppression message. A rate limit with
a cooldown gets a separate notice so an earlier refusal without a delay
cannot hide it. Check each return value in a batch. A missing `data` key can
mean a failed call. An empty list on a successful call means there were no
matching rows.

For batch reads from LangAlpha or Yahoo market servers, retain successful
rows. When a tool returns `rate_limited` with `retry_after_seconds`, skip the
affected item for this batch. Otherwise retry that rate-limited read once.
Report missing items and compute only from available values. This guidance
applies to Python calls after the transport's internal recovery. The client
does not automatically replay a batch.

A partial `get_short_data` result keeps the successful section under `data`
and names failed sections in `errors`. A top-level `retry_after_seconds`
applies to the failed section. Request only that section once the wait expires.

Agent-authored code consumes the return values at runtime. The schema,
docstring and results are all contracts. This document covers the
market-data MCP servers (`price_data`, `options`, `fundamentals`,
`macro`, `yf_*`).

**Direct LangChain tools follow a different `Returns:` rule.** `src/tools/` and
`src/harness/agent/tools/` hold `@tool` functions the agent invokes directly, whose
result is a **markdown report it reads**, not a JSON payload its code parses. Nothing
below about the envelope, the `Returns: dict:` shape, or the no-`Example`/`Note` rule
applies to them, and conforming them to the envelope standard is a mistake: their
`Returns:` is a one-line selection signal, not a machine contract. The docstring rules
shared by both surfaces are in **`src/tools/AGENTS.md`**, which is the general
contract; this file is the market-data MCP specialisation of it.

## Shared market-data arguments

Native finance tools and the `price_data`, `options`, `fundamentals` and
`macro` servers share these keywords. The contract tests compare the public
schemas, including the entire options-chain parameter list and its defaults.
The two paths have different readers. Native tools return a report and an
artifact, while the MCP wrappers return the envelope below.

| Meaning | Public argument | Prior spelling supported where applicable |
| --- | --- | --- |
| One instrument | `symbol` | `underlying`, `underlying_ticker`, `options_ticker`, `ticker` |
| Batch | `symbols` (list of strings) | `tickers`, `options_tickers` (including CSV) |
| Observation window | `start_date`, `end_date` | `from_date`, `to_date` |
| Asset class | `asset_class` | `asset_type` |
| Economic or technical series | `indicator` | `name` on economic series |
| Bar size | `interval` (default `1day`) | `timeframe` on technical series and chart layers |
| Technical calculation length in bars | `lookback` | `period` on technical series |
| Ownership reporting date | `quarter_end` | `period` on ownership reads |
| Statement or estimate frequency | `period` (`annual` or `quarter`) | unchanged |
| Row or period cap | `limit` (positive) | unchanged |
| Inclusive strike filters | `strike_min`, `strike_max` | `strike_price_gte`, `strike_price_lte` |

An option chain takes the underlying's `symbol`. The MCP envelope echoes it.
Each row's `symbol` identifies a contract and feeds option prices or snapshots.
Existing readers can still use the row's `ticker`. Both chain tools default to
20 contracts and accept up to 1000. The bundled MCP previously defaulted to 50.
Expiration filters remain `expiration_date_gte` and `expiration_date_lte`.

The quote tool takes `stock` or `index` and accepts the previous `stocks` and
`indices` spellings. Asset history supports `stock`, `commodity`, `crypto` and
`forex`. The chart layer tool accepts `interval` and retains `timeframe` on
stored chart identities and artifacts.

Yahoo uses the same public argument names. History accepts a duration in
`period` or a pair of dates. Its `start_date` is inclusive and its `end_date`
is exclusive. The earnings calendar includes both dates. Statements keep
Yahoo's quarterly default, expressed as `period="quarter"`. The legacy
`quarterly=False` selects `annual`. Use `sector` and `industry` with Yahoo
slugs. Old `sector_key`, `industry_key`, `start` and `end` keywords still
work in generated Python wrappers and server calls. Screen filters retain
Yahoo's field names and percentage points (`percentchange > 3` means >3%).
Yahoo-specific conventions have their own tests outside the core parity gate.

The bundled servers and generated Python wrappers translate old keywords before
calling a tool. Unknown keywords and duplicate spellings fail before a fetch.
Clients validating against `inputSchema` should send the public names. The
generator uses the required fields’ `examples` to build a runnable call. The wrapper generator also reads
`x-argument-aliases` and `x-legacy-csv` on trusted servers. An HTTP implementation
must handle the new arguments and result order before publishing the updated
`contract/market_data.tools.json`.

**Order change for existing scripts.** Fundamentals, macro and short-data
histories now run oldest first within the selected window. Check for an empty
list and use `rows[-1]` for the latest date in each series. Estimates and
calendars can include future dates. Rankings and paged filings retain their
documented order.

## Result units

The seven native market-data tools and the four LangAlpha MCP servers share
one contract. Every successful response has `data` and `units`. Native tools
put these in their artifact. Their Markdown and cards display percentages.
The price card reads `data.ohlcv` and `data.stats`. The options, movers and
screener cards read `data` directly. The market overview uses `data.indices`
and `data.sectors` lists. An index row has a `symbol`, `ohlcv` and `stats`.
Its units have stable paths such as `indices.stats.volatility`. Saved cards can still read their earlier
`ohlcv`, `stats` or `results` fields. Use `data` for arithmetic. Yahoo shares the result conventions below. Broker schemas remain separate.

Read `units` relative to `data`, joining nested fields with dots and skipping
array indexes. For example, `units["session.change_fraction"]` describes
`data[0]["session"]["change_fraction"]`. Empty data can have an empty map.
Envelope fields like `count` and pagination offsets are outside that map.
The screener compares London price thresholds in pence and returns prices in
pounds. All eight servers publish the shared unit rule in `x-compact-note`
so the agent sees it once before calling any of them.

### Migrating Yahoo scripts

Update saved Python and scheduled jobs together. Old keyword aliases do
not preserve previous output fields or scales. The tool contract is unversioned.

| Earlier Yahoo result | Current result |
|---|---|
| `data["Total Revenue"][date]` | One row per period with `date` and `revenue`. Read `data[-1]` for the latest. |
| `compare_financials` metric maps | `data[symbol]` holds the same rows. `count` totals periods. |
| `surprise_pct=6.7` or `surprisepercent=0.067` | `surprise_fraction=0.067` |
| `epsestimate`, `epsactual`, `numberofanalysts` | `eps_estimated`, `eps_actual`, `number_of_analysts` |
| `regularMarketChangePercent=3` | `change_fraction=0.03` |
| `dividendYield=0.33` or `compare_valuations` returning `dividend_yield=0.33` | `dividend_yield=0.0033`. Remove any division by 100. |
| `payoutRatio` and `trailingAnnualDividendYield` | `payout_ratio` and `trailing_annual_dividend_yield` stay fractions. |
| Analyst targets in declared GBp | GBP in pounds. Check for `provider` when the currency is missing. |
| ESG lookup | Yahoo retired the feed. The old call returns `not_found`. |

Yahoo batches read each canonical symbol once. For example, `BRK.B` and
`BRK-B` share one result, count and retry decision. Yahoo unit paths omit
symbol and exchange keys. For mixed history or dividend
batches, read `data[symbol]["units"]`. A listing can supply a currency code
without establishing whether Yahoo returned pounds or pence. Verify
`provider` and `unknown` scales before calculating, even with a currency code.
A quote currency can differ from `financial_currency` on the same listing.
For major holders, read each row's `unit`.

On Yahoo screens and the earnings calendar, continue with `offset=next_offset`
until the cursor is null. The calendar may require one final empty request.
In `screen_stocks`, `stale_price` compares trades within one page. Across
pages, find the latest `regular_market_time` and flag trades more than
64,800 seconds behind it. A missing timestamp leaves freshness unknown.

For partial multi-symbol history, retry `remaining_tickers` separately.
Fetch older bars for `partial_symbol` in shorter windows. For intraday
bars overlap the boundary day and deduplicate by timestamp.

### Coordinating an upgrade or rollback

Before switching the data service, ship the web readers that understand both
saved artifact shapes. Keep these readers on rollback. Older clients miss
rows under `data` and need a refresh. Switch the data service and the
LangAlpha workers together, service first, then refresh generated wrappers.

Keep the bundled plugins and worker code on the same revision. An old
loader skips all four servers in the new market-data manifest. Follow the
[Compact MCP transition](../deploy/k8s/README.md#compact-mcp-transition)
for shared databases. Block and drain catalog writes before switching
versions, including before resetting Compact to Summary on rollback.

### Migrating saved scripts

Update field access and calculations together, including scheduled jobs and
external HTTP servers. Remove manual division by 100 on converted rates.
Remove multipliers for billions, millions and thousands on economic series.
Economic series keep the key `value` and calendars keep `actual`, `estimate`,
`previous` and `change`. Old formulas can silently produce wrong results.
Check the series or row unit before using these fields in an automation.
Both growth sections use `revenue_growth`, `net_income_growth` and `eps_growth`.
In company performance, `return_1d` and `return_ytd` are fractions.
Read the latest observation with `rows[-1]` after checking for an empty result.

| Quantity | Previous field and value | Current field and value | Unit |
|---|---|---|---|
| Ten-year Treasury yield | `year10=4.5` | `year_10_rate=0.045` | `fraction` |
| Equity risk premium | `totalEquityRiskPremium=5.5` | `total_equity_risk_premium=0.055` | `fraction` |
| Institutional stake | `pctheld=0.057` | `pct_held=0.057` | `fraction` |
| Option volatility | `implied_volatility=0.25` | `implied_volatility=0.25` | `fraction` |
| Option return | `session.change_percent=4` | `session.change_fraction=0.04` | `fraction` |
| Short volume share | `short_volume_ratio=43.3` | `short_volume_fraction=0.433` | `fraction` |
| Free float share | `freeFloat=99.8` | `free_float_fraction=0.998` | `fraction` |
| Dividend yield | `yield=0.34` | `dividend_yield=0.0034` | `fraction` |
| GDP in USD | `value=32.5` billion | `value=32500000000` | `currency` |
| Nonfarm payrolls | `value=134.5` thousand | `value=134500` | `persons` |
| CPI | `value=309.1` | `value=309.1` | `index` |

`data` uses snake_case for field names. It preserves symbols and segment
labels used as dictionary keys. Rates, growth and margins use fractions. Multiply
by 100 once for display as a percentage. A P/E of 20 remains 20. Stock volume
counts shares and option volume counts contracts. For a recognized crypto
or FX pair, volume has provider-specific units. Explicit pairs such as
`BTC-USD` use the pair endpoint even through `get_stock_data`. Prices use major currency
units. Prefer a row's `reported_currency` for financial statements and the
listing currency for quotes. Missing currency is unknown. No FX conversion
takes place. Exchange-local times use an ISO date and time separated by `T`
with the envelope timezone where known. Converted epoch timestamps include
their UTC offset.

A conflicting pair of provider fields or a failed unit conversion leaves the
affected value null. Check `unit_warnings` for the affected paths. Matching
aliases coalesce and a missing alias does not erase a known value.

A `per_row` path varies within the result. Use the calendar row's `unit`, or
`sh_prn` for shares versus principal on a manager filing. Calendar abbreviations
K, M, B and T become absolute numbers without assuming the event measures money.
Treat `unknown` and `provider` as unverified scales. Check the source before
using them in arithmetic. The shared conversion table lives in
`src/data_client/market_units.py`. Extend it with a provider example and a
test at the tool boundary. Never infer a scale from the size of a number.

## Success envelope

```python
{
    "symbol": "0700.HK",           # canonical display spelling; key is always `symbol`
    "interval": "1min",            # echoed when the tool takes one (canonical vocab)
    "currency": "HKD",             # ISO 4217 of the price fields, when known
    "timezone": "Asia/Hong_Kong",  # IANA tz of timestamp strings, when known
    "count": 3,                    # plain int — total records in `data`
    "units": {"close": "currency", "volume": "shares"},  # sample paths
    "data": [...],                 # THE record payload — always this key
    "source": "langalpha-data",    # provider that served the request
    # tool-specific echo keys (period, data_type, ...) may follow
}
```

Rules:

- **`data` is the one payload key** — never `rows`, `results`, or per-tool names.
  A list of records, or a dict of lists for multi-section payloads (e.g. all three
  financial statements). `count` is the total across sections. A single
  summary such as the ownership breakdown is an object with a count of one.
- **Time-ordered lists are ascending (oldest → newest)**, stated in the docstring.
  A list that is not a time series states its own order instead: a ranked list
  (13F holders by shares, a portfolio by value) names its ranking, and a list of
  filings read a page at a time (Form 144 notices) runs newest filed first, so
  its first page holds the latest.
- **Timestamps** are exchange-local strings `"YYYY-MM-DD"` or `"YYYY-MM-DDTHH:MM:SS"`,
  self-described by the envelope `timezone`.
- **Prices are major units** of `currency` (pence/GBX converted to pounds, etc.).
- **Symbols** go through `market_protocol.symbology` at the boundary; the echoed
  `symbol` is the canonical display spelling, regardless of what the caller passed.
  `price_data` echoes the spelling that asks for the instrument again
  (`to_request_spelling`: `AAPL`, `0700.HK`, `^GSPC`): its `symbol` is sent back to
  fetch more bars, and a bare `SPX` there names the stock listing.
- **`get_asset_data` answers in the class asked for** (`mcp_servers/_asset_class.py`):
  FMP reads a symbol alone, so `CL` as a commodity was Colgate-Palmolive. A
  symbol is resolved in its class (`CL`, `WTI` and `CL=F` are `CLUSD`) or refused
  with what to use. An index spelling under `stock` is answered and labelled `index`.
- **Interval vocab**: `1min|5min|15min|30min|1hour|4hour|1day|1week|1month`.
  Provider-native spellings (`1m`, `1wk`, `daily`, ...) are accepted as input aliases
  and normalized; native-only granularities a provider supports may pass through but
  must be documented in that tool's docstring.
- LangAlpha and Yahoo return snake_case fields. Preserve identifiers in maps
  keyed by symbol or exchange. Document the normalized fields.
- **A read a page or row cap cut short says so**: `truncated: true` beside `data`
  (`make_response(truncated=...)`), absent on a complete read. A cut read keeps
  the end its reader wants and the docstring names the end lost: price and rate
  history keeps the newest rows, a calendar keeps the start of its window and
  loses the latest dates. Reads that walk several pages or calls (LangAlpha Data
  cursors, FMP's 90-day and 4,000-row windows) walk from the kept end so the cap
  always falls on the other, and drop a row identical to one already read. A
  vendor refusal part-way through such a walk fails the read: `truncated` means
  only a size cap.
- Yahoo statements keep the newest nonempty periods. If `truncated` is true,
  repeat with `limit=available_periods`. For `compare_financials`, retry only
  the symbols in `available_periods_by_symbol` with the largest count as
  `limit`. Each count includes the periods already returned.
- **A paged read carries `offset` and `next_offset` (null on the last page) in
  place of `truncated`**: the caller sized the page, so the read is not cut
  short. `_envelope.page_error` refuses a `limit` over the tool's cap with
  `invalid_argument`, and `_envelope.page` cuts a ranked list into pages.
- Yahoo screens and earnings calendars use live offsets. Follow `next_offset`
  until null, even on a calendar page with no rows after filtering. A full
  page without a total advances by the upstream row count. On a terminal
  page, `end_unverified: true` means Yahoo did not confirm the end. Rows can
  move between reads even when a total is present. Deduplicate by symbol
  (and event for calendars) and disclose possible omissions in exhaustive scans.
- **Bars missing inside the window say so**: `incomplete: true` beside `data`
  (`make_response(incomplete=...)`) when the source reports sessions missing
  within the window it was asked for (a CN refetch that failed), absent
  otherwise. It is not a cap and names no end.
- **A failed source a fallback stood in for says so**: `fallback_from: "<source>"`
  beside `source` when the read's first source failed (an error, not an empty
  answer) and the next one answered, absent otherwise. If the next source has no
  rows, the read is `upstream_error`: an empty success would read as "nothing
  to report". If it fails too, its error stands, its detail naming the first
  failure. Today this is the CN branch of the fundamentals tools and of the
  daily stock bars (`tushare`, then FMP).

## Error envelope

```python
{"error": "<machine_code>", "detail": "<human-readable message>", ...context keys}
```

`error` is one of: `invalid_argument | unsupported_interval | not_found |
auth_failed | rate_limited | upstream_error | client_unavailable | rebuilt`
(`rebuilt`: a page asked of a build its source has since replaced; page again
from offset 0). Raw exception
text never lands in `error`; a sanitized summary may go in `detail`. Context keys
(`symbol`, `supported`, `retry_after_seconds`, ...) are welcome. A LangAlpha Data
route's own `detail` reaches `detail` word for word, a not-ready 503's included
(`_ownership.route_error`): the route writes it for the agent, saying when a
retry can work or which period to pass instead.

Use the shared helpers in `_envelope.py` (`make_response`, `make_error`,
`normalize_interval`) rather than hand-rolling either shape.

## Published output schemas

Every tool's return annotation is an `output_model()` subclass built in
`_schemas.py`: `tools/list` publishes the tool's precise success∪error envelope
as `outputSchema`, and successful calls carry the returned dict verbatim in
`structuredContent` alongside the JSON text block. Validation stays permissive
by construction (`RootModel[dict]` — any mapping validates), so an error
envelope can never become an `isError` exception via schema validation, and
open-ended echo keys or vendor drift never hard-fail a tool.

Construction rules (both SDK eras derive these identically):

- Root is `type: "object"` + `additionalProperties: true`, with a **sibling**
  `anyOf` of the arms' required-key sets (`["count","data","source"]` vs
  `["error","detail"]`). Never a root `anyOf` (breaks pre-2026 `tools/list`
  parsers) and never a Python union annotation (the SDK nests unions under a
  `result` wrapper). All eight market servers also require
  `units` on success.
- Envelope tools build schemas with `envelope_schema(data_shape, frame=, echo=)`;
  `data` is described at container level only (`RECORDS`, `RECORDS_BY_KEY`,
  `OBJECT`, `OBJECTS_BY_KEY`, `ANY`). Financial statements use a nested
  `anyOf` for `RECORDS` and `RECORDS_BY_KEY` depending on `statement_type`.
- An arm's required set must hold for **every** reply on that arm: the v2 SDK
  client auto-validates results, so a reply matching neither arm fails the call.

Return annotations are **not** prompt surface: the docstring lock does not
cover them and wrapper return types stay docstring-derived. Warm sandboxes pick
schema edits up on their own — server files resync by content hash and
`_schemas.py` ships via `_MCP_SHARED_RUNTIME_FILES`.

## Docstring standard

Use the sections below in order. Omit `Args` for a tool with no parameters. Target ≤800 characters total.

```
<1-2 lines: what it does + when to use it.>
<0-2 lines: hard constraints — symbol formats, interval vocab, limits.>

Args:
    symbol: Ticker — US "AAPL", HK "0700.HK", A-share "600519.SH".
    interval: One of 1min|5min|15min|30min|1hour|4hour|1day.

Returns:
    dict: {symbol, interval, currency, timezone, count, data, units, source}.
    data: list of {date, open, high, low, close, volume}, ascending (oldest
    first); date is exchange-local "YYYY-MM-DD[THH:MM:SS]"; prices in
    `currency` major units. On error: {error: <code>, detail}.
```

The prompt and generated wrappers use the same section headings and return
types from `src/harness/core/mcp_schema.py`.

- Start `Args:` and `Returns:` on their own lines. Indent parameter names under
  `Args:` so a parameter named `returns` stays in the argument list.
- The first `Returns:` line starts with `dict:` (or `list[dict]:`) so the generated
  wrapper gets a real return-type hint instead of `-> Any`.
- Ordering, timestamp format/timezone, currency semantics, and the error shape live
  *inside* the `Returns:` block — that is the text that survives extraction.
- Keep `Returns:` last. Put usage constraints in the summary and omit separate
  `Example:` and `Note:` sections.
- A docstring change needs no version bump to reach warm sandboxes:
  `MCP_CLIENT_CODEGEN_VERSION` is derived (runtime source + emission-probe hash,
  under a hand-set major), and server files resync by content hash regardless.

## Nested inputs

Declare keys and required fields on each object. Generated Markdown and
Python docstrings summarize nested inputs with the wire keys, required
keys first and `?` on optional keys. Give each union branch a `const` or
`enum` for its discriminator. Only local definitions are expanded.

Passing `None` for an optional wrapper argument omits it. For a required
argument or a key inside a supplied object, `None` sends JSON `null`.

The summary marks omitted detail with `...`. Complex intersections and
inputs beyond the tool's size or traversal budget can have no summary.
Keep essential constraints that need explanation in `Args:`.

When changing the nested summary format, bump `OVERLAY_SELECTION_VERSION`
in `src/harness/core/sandbox/tool_overlay.py`. This refreshes workspace
docs and wrappers without restarting the computer's MCP supervisor.

## Examples for generated calls

For a tool that only reads data, use `@mcp.tool(annotations=READ_ONLY)` from
`mcp_servers._inputs`. Give each required input a public, representative value.
Use `symbol: Ticker` for a stock, `tickers: Tickers` for a list, or a field such
as `indicator: Annotated[str, Field(examples=["rsi"])]`. A field example keeps
the input required. Set a default only when the tool should use it at runtime.

When inputs depend on one another, supply complete objects in
`inputSchema.examples` if your server supports them. The generator tries those
first. Otherwise it fills each required input from its examples, default, then
enum values, in that order. Use values that work together, such as an option
contract and a date range before its expiration.

The wrapper and Markdown show the same call. A tool without an explicit
`readOnlyHint: true`, a tool marked destructive, or a tool without a complete
valid example gets only an import in Markdown. Workspaces on one computer share
the server's wrapper and Markdown. If their cached snapshots disagree about
a tool's read-only hint, the shared docs omit that call until the snapshots
agree or the dissenting workspace stops using the server. Hints affect
documentation only.
Keep credentials, private IDs and host-filled arguments out of examples.
If callers must supply a vault secret, leave the call out and document how
to retrieve the secret in the argument description.

Validation checks the request the wrapper sends, including optional defaults.
The generator uses the declared JSON Schema dialect or 2020-12 when omitted.
It skips examples for unknown dialects, schemas that require reference resolution,
regular expressions, uniqueness checks, `unevaluatedProperties` or
`unevaluatedItems`, and schemas over the size or depth limits. Each validation
attempt counts the encoded rule length times the encoded input length against
a shared budget for that tool. If the budget runs out, the docs keep the import
and omit the call. Validation cannot confirm that a dated contract is still listed.

## Content pinning

The tuned wording is itself part of the contract. Every agent-facing docstring and
signature (the market-data MCP servers above **plus** the direct tools in
`src/tools/market_data/tool.py`) is snapshot-locked in
`tests/unit/mcp_servers/agent_docstring_lock.json` and enforced by
`tests/unit/mcp_servers/test_agent_contract.py::test_docstrings_match_tuned_lock`,
which runs in the default unit suite.

The lock covers the source wording, parameter names and required inputs. Adding
examples to an input schema leaves those pins unchanged. The generated-call
test checks those examples against the actual wrapper and the published schema.
Changes to the locked text or parameters follow these rules.

- **Never** rephrase or "improve" these docstrings as a side effect of other work.
  If the gate fires and you didn't mean to change a docstring, restore the locked
  wording.
- An **intentional** contract change must follow the standards in this document,
  be reviewed, and then regenerate the lock:

  ```bash
  uv run python scripts/utils/update_agent_docstring_lock.py
  ```

  The pin test itself is read-only by design (it can never self-heal); the
  script is the lock's only writer. Commit the regenerated lock together with
  the docstring change so the diff shows both sides.

## Exported tool list

`mcp_servers/contract/market_data.tools.json` holds the `tools/list` of the four
market-data servers (`price_data`, `fundamentals`, `macro`, `options`): each
server's name and every tool's name, description, input schema, output
schema and annotations, exactly as the SDK sends them. A deployment that serves these servers
over HTTP from another implementation publishes this file as its tool list, so
skills, prompts and generated wrappers see the same surface on either path.
That implementation still has to return the envelope and row fields described
above.

`tests/unit/mcp_servers/test_market_data_tool_export.py` fails when the file no
longer matches the servers. After an intentional tool change, regenerate it and
commit it with the change:

```bash
uv run python scripts/utils/export_market_data_tools.py
```
