---
name: trade-plan
description: "Short-horizon trade plan on one instrument (stock, index, FX pair, commodity, crypto) for the next day to few weeks: bias and timing, a review of the last plan, a setup table with entries, stops, targets and windows, book rules, the event calendar mapped to actions, and what changes the view. Triggers on trading ideas this week, trade setups, levels to trade, weekly plan, how to trade X this week, swing trade, entries and stops."
---

# Trade Plan

A plan the reader trades from, not a report they study. The first screen carries the bias, the timing and every setup with its entry, stop, targets and window; the analysis that justifies them comes after, compressed. A plan that needs three screens of macro before the first level has put the work in the wrong order.

Evidence labels, source tiers, staleness, the readiness posture and the intake limits: `.agents/skills/research-conventions/SKILL.md`, read before the first figure. This skill carries a registered extension in `.agents/skills/research-conventions/references/judgment.md`: it prints entries, stops, targets, time windows and risk as a fraction of a stated loss budget.

A position thesis on a named security over months is `.agents/skills/trade-pitch/SKILL.md`. This skill is the tactical layer: levels and timing inside a stated horizon, usually this week.

## Workflow

### 1. Intake, and the last plan

- **Horizon**: the current week unless the user says otherwise; the plan ends at a stated time.
- **Instrument and venue**: say which you quote (spot or a futures contract) and the basis between them, once, with its as-of. Every level in the plan is on that one venue.
- **Loss budget**: what the reader allows per setup or per week, if they said. Otherwise size against a budget they bring ("each setup risks a quarter of your weekly loss budget"), never a dollar amount or a unit count.
- **The last plan**: look for `{task}/trade_plan_<instrument>_*.md` and earlier threads on the instrument. When one exists, the new plan opens by grading it: each setup filled or not, where it exited, the result in R, and what to do with anything still open (`hold`, `trim`, `exit`, a tightened stop or a time stop). Say plainly when the last call was wrong and what it missed.

### 2. The tape

- Price and its as-of from `get_asset_data` (`get_stock_data` for a single name), daily history from `get_daily_prices`.
- Structure: recent swing highs and lows, prior day and week high and low, the moving averages the market watches, any level tested twice.
- **Noise**: ATR(14) and the one-standard-deviation move over the horizon. A stop inside that band is a coin flip, and the band sets the range the plan trades and the no-trade zone in its middle.

### 3. What moves it this week

- At most three drivers, each with its direction and the evidence for it. A driver that cannot be tied to a release, a flow or a level this week belongs in the appendix.
- Positioning from `get_cot_positioning` for futures, FX and commodities: the level, the weekly change and its percentile of the past two years. Short interest and options positioning for a single name.
- The calendar from `get_economic_calendar` and central-bank dates, plus the instrument's own events (earnings, index rebalances, expiries).
- A level from your own model (a replica of systematic signals, a fitted channel) is labelled as yours in the sentence that uses it, never presented as an observed flow.

### 4. Setups

Two to four, in one table. Each row:

| # | Setup | Entry | Stop | TP1 / TP2 | R at TP1 / TP2 | Window | Kill if |
|---|---|---|---|---|---|---|---|

- **Entry** is a zone, or a trigger written as an observable event ("daily close above 3,780"). Breakouts trigger on a close, never an intraday touch.
- **Stop** sits at the level that proves the setup wrong, outside the noise band from step 2. A stop placed to make the R look good is the most common way a plan lies.
- **R** is computed from the middle of the entry zone, not estimated. Below about 1.5R at TP1, drop the setup.
- **Window** is the days the setup is valid, tied to the calendar: a fade before the data, a trend entry after it.
- **Kill if** names what voids the setup before its stop is hit (a print, a dollar level, a close elsewhere).
- Setups that contradict each other are separated by window or by trigger, and each says which. A counter-trend setup is marked so and sized smaller.

### 5. Book rules

State them under the table, short:

- Risk per setup as a fraction of the loss budget; counter-trend at half.
- One directional position at a time, unless the plan says why two coexist (a spread is one position).
- At TP1, take half and move the stop to entry.
- The no-trade zone: the middle of the range, by level.
- Time stops: flat by a named time before the event that would gap it, and by the end of the horizon.

### 6. Calendar mapped to the plan

| When (with time zone) | Event | Consensus | A surprise means | What the plan does |
|---|---|---|---|---|

Only events that change an action. "Strong print favours setup 1" or "flat on shorts before it" belongs in the last column; an event with no action is cut.

### 7. What changes the view

Two to four triggers, each a close or a print that flips the plan and the setup that takes over. A scenario tree (three branches whose probabilities sum to 100, each with a path and a closing range, and the probability-weighted close computed rather than guessed) goes here when the week has a binary event.

## Output

**Actionability leads.** In order:

1. **Headline**: one line, the plan in plain words ("Trade the range, short the top early in the week, then lean long from Wednesday").
2. **Bias and timing**: one or two sentences, with the single reason that sets them.
3. **Last plan**: the grading from step 1, when there was one.
4. **Where it is**: price, as-of, venue and basis, the range, and the noise band. Six lines at most.
5. **Setups**: the table, then the book rules.
6. **Calendar**: the table from step 6.
7. **What changes the view**.
8. **Why**: the drivers, positioning, levels table and scenario tree, compressed; then sources and as-of times.

The first screen must reach the setup table. The body through item 7 runs about one page; the appendix may run longer when it earns its place, and is the first thing cut. Depth bands and the cut order: `.agents/skills/research-conventions/references/depth.md`.

## Deliver

Save the plan to `{task}/trade_plan_<instrument>_YYYY-MM-DD.md`, so next week's plan finds it and grades it. A chart of the levels, when there is one, saves beside it. The chat reply carries the headline, the last-plan grading, the setup table and the book rules, and links the file for the rest.

## Important notes

- No setup in the middle of the range: the payoff there is poor both ways, and saying so is part of the plan.
- The plan says what it does not know: a missing loss budget, a stale positioning print, a level from your own model.
- "No setup this week; the range is too narrow for the noise" is a complete plan, and better than a forced trade.
- Levels are on one venue. Mixing spot and futures levels in one table is the error most likely to cost the reader money.
