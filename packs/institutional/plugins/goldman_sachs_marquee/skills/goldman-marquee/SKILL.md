---
name: goldman-marquee
description: "Goldman Sachs Marquee data read in code: GIR forecasts (GDP, inflation, policy rates, FX, gold, oil, metals), GS indicators (Financial Conditions Index, Risk Appetite Indicator, Current Activity Indicator, MAP data surprises, Equity Risk Barometer, GSDEER/GSFEER FX fair value, fund positioning), GS FX spot and forwards, swap, swaption and cross-currency curves, GS baskets. Triggers on Goldman, GS, GIR or Marquee, GS forecasts, financial conditions, risk appetite, activity nowcast, FX fair value."
---

# Goldman Sachs Marquee

Marquee is reached through the `gs_marquee` server, always from code. A dataset read can return thousands of rows. Keep them in the sandbox: load them into pandas there, and print only the numbers the answer uses. The model should never see a raw read.

Marquee holds macro, FX, rates, commodities and GS baskets for this deployment. Single stocks are not in its asset store: take equities from the built-in market data servers.

## Find, check, read, reduce

```python
import pandas as pd
from tools.gs_marquee import search_datasets, describe_dataset, query_dataset, resolve_assets

# 1. Find (skip when the map below names the dataset). Only entitled sets come back.
for d in search_datasets(query="financial conditions")["data"]:
    print(d["dataset_id"], "|", d["name"], "|", d["dimensions"], d["measures"])

# 2. Check its keys and the values they take before filtering on them.
meta = describe_dataset(dataset_id="FCI", coverage_limit=60)
print(meta["dimensions"], meta["latest"], sorted(c["geographyId"] for c in meta["data"]))

# 3. Read a range, or latest=True for the newest row of each key.
res = query_dataset(dataset_id="FCI", where={"geographyId": ["US", "EAagg", "CN"]},
                    start="2025-01-01", fields=["fci"])
if "error" in res:
    raise SystemExit(f'{res["error"]}: {res["detail"]}')  # auth_failed: say so, never substitute silently
df = pd.DataFrame(res["data"])
assert not res.get("truncated"), "narrow the window or the filter"

# 4. Reduce: a few lines that carry the answer.
wide = df.pivot(index="date", columns="geographyId", values="fci")
print("level", wide.iloc[-1].round(2).to_dict(), "| 1m change", (wide.iloc[-1] - wide.iloc[-22]).round(2).to_dict())
```

- FX, rates, commodity and basket sets filter on `assetId`, Marquee's own id. `resolve_assets(identifiers=["EURUSD", "XAUUSD"])` maps Bloomberg ids to it, and every read adds `bbid` beside each `assetId`.
- A key is every dimension of the set, horizons included. Filter them in `where` (`"forecastPeriod": ["3m", "6m", "12m"]`): a forecast set carries about 40 horizons a day, so a year of one asset unfiltered passes the 5,000-row cap.
- Save a frame you will reuse to the workspace (`df.to_parquet(...)`) and read it back, instead of reading it from Marquee again.
- Aggregates end in `agg`: the euro area is `EAagg`, the world `GLagg`. A filter value the set lacks returns no rows rather than an error, so check the values `describe_dataset` lists first.
- Third-party index members (S&P, MSCI) are refused; `get_basket_constituents` serves GS baskets and indices.
- Units are in `describe_dataset(...)["fields"]`. Read them before quoting a level: swap `rate` is a decimal (0.032 is 3.2%).

## Which dataset answers what

Checked against this deployment's app on 2026-12-15. `search_datasets` shows what is readable today.

| Question | Dataset | Filter | Value |
|---|---|---|---|
| GS forecast for GDP, inflation, policy and bond rates | `ECONOMIC_FORECASTS_V2_STANDARD` | `geographyId`, `metricName` (`gdp`, `core_pce`, `core_cpi`, `10_year_interest_rate`, ...) | `forecastValue` |
| GS FX forecasts | `FXFORECASTS` | `assetId` of a `USDxxx` cross; `relativePeriod` 3m/6m/12m | `fxForecast` |
| GS commodity forecasts (gold `GC`, Brent `CO`, WTI `CL`, copper `LP`, ...) | `COMMODITIESRESEARCHFORECASTS` | `assetId`; `forecastPeriod` 3m/6m/12m, quarters, years | `forecastValue` |
| FX fair value | `GSDEER_GSFEER` | `assetId` of a `USDxxx` cross | `gsdeer`, `gsfeer` |
| Financial conditions, and what drives them | `FCI` | `geographyId` | `fci`, `realFCI`, `*Contribution` |
| Risk appetite, by factor | `RAI` | `geographyId` `GLagg`; `metricName` `rai_headline`, `rai_equities`, `rai_fx_gold`, ... | `metricValue` |
| Growth nowcast (monthly) | `CAI` | `geographyId`; `metricName` `CAI_HEADLINE` or a sector contribution | `metricValue` |
| Data surprises | `MAP` | `geographyId`; `metricName` `map`, `map_21d_ma`, `map_sector_*` | `metricValue` |
| Equity drawdown risk | `EQUITY_RISK_BAROMETER_V1_STANDARD` | `geographyId`; `metricName` `erb_headline` or `erb_component_*` | `metricValue` |
| Bond fund positioning | `RATES_INDICATORS_V1_STANDARD` | `geographyId` `US`; `metricName` `fund_positioning_indicator`, ... | `metricValue` |
| FX spot, forward points | `FXSPOT_STANDARD`, `FXFORWARDPOINTS_STANDARD` | `assetId` (EURUSD, USDJPY and their inverses) | `spot`, `forwardPoint` |
| Swap curves, cross-currency basis, swaption vol | `SWAPRATES_STANDARD`, `IR_XC2`, `IR_SWAPTION_VOLS_V1_STANDARD` | `assetId` (`describe_dataset` lists the curves), `tenor` | `rate`, `basis`, `impliedNormalVolatility` |
| GS thematic and flagship baskets | `GSCB_FLAGSHIP`, `CUSTOM_BASKETS_LEVELS`; members via `get_basket_constituents` | `assetId` | `closePrice` |

## Traps

- GIR quotes FX forecasts and fair values against the dollar: `USDEUR` is 1/EURUSD and `USDGBP` is 1/GBPUSD. Invert them before comparing with spot quoted the other way.
- The forecast sets mix horizons (`3m`, `12m`), calendar months (`2027M3`), quarters and years in one column. Pick one family, and state which one you used.
- Monthly sets (`CAI`, `ECONOMIC_FORECASTS_V2_STANDARD`) date each row by its period. A read through today ends at the last published month, so print the `date` beside the value.
- A forecast is GIR's view, not data: label it as Goldman's, with its date.

## Goldman's own framing

`search_research_widgets(query="gold")` returns the questions Goldman's analysts chart, each with the datasets behind it. Use it to find a lens or a dataset, never as a source of numbers:

```python
from tools.gs_marquee import search_research_widgets
for w in search_research_widgets(query="gold")["data"]:
    print(w["widget_id"], "|", w["title"], "|", w["datasets"])
```

## Goldman's published content

`list_research_content(from_date, to_date)` reads Goldman's published content from Content Services (GS Publishing), a separate entitlement from the datasets. Where the app lacks it, every call is `auth_failed` saying so: say that once and answer from the datasets. Records come back as Goldman sends them, so look at one record's keys before relying on a field, and keep the text in code:

```python
from tools.gs_marquee import list_research_content

res = list_research_content(from_date="2026-12-08", to_date="2026-12-15", limit=20)
if "error" in res:
    print(res["error"], res["detail"])          # not entitled: no content to cite
elif res["data"]:
    print(sorted(res["data"][0]))               # the fields, before reading any
```

## Citing

Give the source as Goldman Sachs Marquee, then the dataset name and its latest date: "GIR Commodities Research Forecasts (Marquee), 2026-12-15".
