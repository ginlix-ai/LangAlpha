---
name: jpm-dataquery
description: "J.P. Morgan DataQuery, the data behind J.P. Morgan Markets, read in code: dataset search, instruments and attributes, time series by DataQuery expression (bond yields and curves, swap rates, index returns, CUSIP/ISIN histories), and grids such as volatility surfaces. Triggers on J.P. Morgan, JPM Markets, DataQuery or DQ, DB(...) expressions, JPM index or curve data."
---

# J.P. Morgan DataQuery

DataQuery is reached through the `jpm_dataquery` server, always from code. The tool names and their arguments are J.P. Morgan's: read `.agents/tools/docs/jpm_dataquery/` once before the first call, and call them as `from tools.jpm_dataquery import ...`. A series can be thousands of points: load it into pandas in the sandbox and print only the figures the answer uses.

## Find, then pull

1. **Search first** unless the user gave an expression or a dataset (group) id. Search takes plain words ("usd treasury 10y yield", "emerging market swaps") and returns group ids, instrument ids and ready expressions, best first.
2. **Look inside a group** when search lands on one: its instruments (with CUSIP and ISIN), its attributes (each with its expression) and its filters (currency, country).
3. **Pull by expression** when you have one, by instrument when you have its id, or a whole group with a filter. Ask for the window the answer needs, never a full history to cut later.

## Expressions and parameters

- An expression names one series: `DB(<group>,<instrument>,...,<attribute>)`, e.g. `DB(FHRA,05Y,MIDYLD)`. A grid is `DBGRID(...)`, e.g. an equity volatility surface.
- Dates are `YYYYMMDD` or relative: `TODAY`, `TODAY-5D`, `TODAY-1M`, `TODAY-1Y`.
- Frequency: `FREQ_DAY` (default), `FREQ_WEEK`, `FREQ_MONTH`, `FREQ_QUARTER`, `FREQ_ANN`. The calendar defaults to `CAL_USBANK`; missing points stay missing unless you pick `NA_LAST`, `NA_NEXT` or `NA_INTERP`, and you say which you picked.
- Reference data alone (names, identifiers) is the default answer of an instrument read; ask for the series with the data option `ALL` or `NO_REFERENCE_DATA`.

## Errors

- A dataset the client is not entitled to comes back refused: say which one, and do not fill in from another source unasked.
- "Not set up here" or a refused sign-in is the deployment's: name it once and carry on without DataQuery.

## Citing

Give the source as J.P. Morgan DataQuery with the expression and the last date shown: "DB(FHRA,05Y,MIDYLD), J.P. Morgan DataQuery, 2026-12-14".
