# Personal MarketView layouts

A layout follows the user's account across workspaces and computers. A preview is private. The user chooses whether to save it or apply an update.

When asked what is possible, suggest two or three concrete changes tailored to the current view. Explain what a click would reveal. For a request outside the built-ins, consider a pane drawing, custom panel or selection rule before declaring it unsupported. Describe the result in the user's terms. Keep file formats and validator errors out of the reply unless asked.

1. Write a JSON file like the example below. For a saved layout or a preview, start with `la layouts get ID --json` and edit its `layout` object. Find IDs with `la layouts list`. For a built-in example or a browser import, use the visible pane settings to make a new layout. Leave out readouts, dates, IDs and revision metadata.
2. Render privately with `la layouts snapshot layout.json --symbol NVDA`. Open the returned PNG with Read. Check candle spacing, legibility and whether the panels fit without scrolling. Simplify the draft if needed and check it again before publishing.
   - By default the draft uses the user's chart size and theme when available. Use `--view user` to replay visible dates and the selected period when the draft contains the same panel. Test other sizes with `--view mobile`, `--view desktop` or `--width 820 --height 560`. Use `--theme light` or `--theme dark` to override the theme.
   - For questions about what the user sees right now, run `la layouts inspect --current` and open its PNG. This captures the visible layout in the tab that sent the message while it stays open. After revising a preview, compare the report’s `updated_at` with the publish result. An older timestamp means the user still sees the previous version. If live inspection is unavailable, label the image as a draft rendering.
   - For interactive layouts, also snapshot with `--select PANEL:CHOICE` and open that PNG. This clicks the real panel. Use a month (`monthly-returns:2025-03`), a ranked match (`similar-periods:1`) or a custom panel's 1-based hit number. The report lists available choices.
   - Check candle bodies and wicks at the user's size and after a click. If the report flags stretched or crowded candles, adjust the context and render again. Keep explicit user ranges and manual zoom. For short selections, check a wide screen too (`--width 1800 --height 900`).
3. Publish with `la layouts publish layout.json --symbol NVDA --json`, using the ticker the user is viewing.
   - For a saved layout, add `--update ID --revision N` with the saved revision you read.
   - To refine an open preview (revision 0), add `--replace-preview ID --seen TIME` with its exact `updated_at` value. This keeps its link and any proposed update target.
   - If the version changed, read it again and reconcile the user's request with the newer edits.
4. Give the user a Markdown link to the returned `path` and describe what changed. In desktop chat a layout link with a symbol opens beside the conversation. The arrow pointing out of a square opens it in MarketView. Users can also find previews under the grid icon above the chart. Only say it is saved once the user has saved it.

```json
{
  "name": "Semiconductor watch",
  "description": "Track price, momentum and relative performance against SMH.",
  "arrangement": "grid",
  "sessions": 126,
  "panes": [
    {"study":"price","symbol":"$symbol","ma":[20,50],"candle":"hollow","volumeOverlays":["session","profile"]},
    {"study":"price","symbol":"SMH"},
    {"study":"rsi","symbol":"$symbol","period":14},
    {"study":"strength","symbol":"$symbol","benchmark":"SMH","period":21}
  ],
  "panels": ["monthly-returns"]
}
```

- Use 1–4 daily panes in a `grid` or `stack`. `$symbol` follows the selected ticker. An uppercase ticker pins that pane or benchmark. Choose 10–1260 sessions. Auto fits as many candles as the width allows up to this limit.
- `price` and `drawdown` need only a symbol. `index` also needs a benchmark. Indexed percentage returns and drawdown start at the first visible session of each pane.
- On a `price` or `breakout` pane set `candle` to `standard` (default), `hollow`, `heikin-ashi`, `ohlc` or `volume-profile`. Hollow bodies closed above the open, with color relative to the prior close. Heikin-Ashi smooths the drawing. Read actual prices from OHLC, quotes and indicators.
- For a distribution inside each candle use `"candle":"volume-profile"`. Auto gives each outline room. Gray covers the 70% value area, blue the tails and pink the busiest band. Daily profiles estimate volume from regular-session 5-minute bars. If outlines appear alone, check the caption for missing data or zoom in. On the single chart choose 5m or longer.
- On either pane combine any distinct `volumeOverlays` (default `[]`). Use `session` for bottom bars, `bubbles` for circles at each close sized by volume and `profile` for horizontal bars by price. The profile tracks the visible range. Its POC marks the busiest estimated band. Volume is spread evenly across each bar's high–low range. Never describe it as trade-level data.
- To switch styles, click the candle icon next to the pane ticker and toggle each overlay separately. Save the layout to keep changes. The single chart's picker sits beside the interval and remembers its settings in this browser. The profile draws over the chart without changing candle spacing.
- `breakout`, `volume` (relative volume), `volatility` (annualized) and `rsi` require a period. `strength` (return difference in percentage points) and `correlation` require a period and benchmark. Periods are integers from 3 to 200. Only price and breakout accept `ma`, up to four distinct periods.
- `panels` optionally lists one or two items. Mix `"monthly-returns"`, `"similar-periods"` and custom objects. Include a price or breakout pane on `$symbol`. Historical matches show past outcomes.
- For panel clicks, set top-level `onSelect` keyed by panel ID. Prefer `{"before":"auto","after":0}` for each rule. Auto adds dimmed earlier sessions as the pane widens, keeping the selection and its endpoint intact. Use a numeric `before` for an exact lead-in. Both counts accept 0–252 sessions. Only increase `after` when the user wants later outcomes visible.
- Optional `opacity` sets candle and wick strength for `before`, `selected` and `after` (0.1–1, default 1 except 0.4 for automatic earlier context). Moving averages stay solid. Without a rule the chart ends at the selection. Keep clicked dates out of saved JSON. `selectedPeriod.close` is the selection's close when later sessions are visible.
- For a new calculation, visualization or control, author a panel using `.agents/skills/chart-annotation/references/custom-panels.md`.
- Give the layout a short name (1–38 characters starting with a letter or digit) and optionally a one-line description up to 160 characters.
- Each instrument keeps its own sessions. Comparisons use dates shared by their two symbols. Read pane values and moving averages at `asOf`. The visible window can continue through later dimmed candles. When Sync is off, check each pane's visible dates before comparing values. The quote above the layout stays current even when the user inspects a historical period.

## Draw on price candles

For rules that follow the symbol and new bars, set `draw` on a price or breakout pane. Supply a synchronous JavaScript function body as a string (up to 16,000 characters). Serialize with JSON. It runs in an isolated worker with two seconds, no network, DOM or imports. Use `symbol`, `dark` and `bars`, the pane's loaded daily history through its endpoint, oldest first. A bar has `date`, `open`, `high`, `low`, `close`, `volume`. Check for short history and missing volume.

Use up to 6,000 commands. Indices are integers from 0 through `bars.length - 1`, prices are numbers, colors are `#RRGGBB`. Coordinates follow zoom and pan. Drawings don't change the price scale.

- `paint(i, color)` colors a candle and wick.
- `line(i, price, j, price2, color, width)` joins two points. Width is optional (0.5–6 pixels).
- `zone(i, price, j, price2, color)` shades a rectangle.
- `mark(i, price, color, text)` places a dot with an optional short label (up to 32 characters).

For example, highlight each close above the prior 20 highs:

```js
for (let i = 20; i < bars.length; i++) {
  const level = Math.max(...bars.slice(i-20, i).map(b => b.high));
  if (bars[i].close > level) {
    paint(i, '#149e91');
    line(i-20, level, i, level, '#149e91');
  }
}
```

Check the rendered draft for crowded labels. Use a custom panel for separate graphics or clickable controls.
