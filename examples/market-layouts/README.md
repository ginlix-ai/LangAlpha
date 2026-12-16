# Market View layouts and offline development harness

A layout belongs to a personal library. The viewer uses simulated daily bars offline or the app's daily data loader on a running development stack. A layout has no workspace or chat reference.

## Inside Market View

Open `/market?symbol=GOOGL&layout=peer-divergence` or use **Layouts** in the chart toolbar. **Import layout JSON** saves a personal copy. Older browser imports stay local until you save them. Personal layouts and private previews are stored by the finance pack (migration 0002).

The picker includes **Pattern explorer**, **Big moves**, **Three timeframes**, **Breakout radar**, **Peer divergence**, **Drawdown replay**, **Volume map**, **Opening range** and **Squeeze replay**. Three timeframes opens daily, hourly and 15-minute candles together. Use Peer divergence to compare a ticker with a stock or market ETF. Existing `layout=trend-vs-market` links still open the original four-pane grid.

Use `la layouts publish regime.json --symbol GOOGL --json` for a preview. Open the returned path in the app and choose **Save layout**. The [agent guide](../../plugins/langalpha_deliverables/skills/chart-layout/SKILL.md) links to the schema, panel API and revision flow. To restore an earlier version, choose **Edit layout**, then **Load revision** for the version you want. Saving creates a new revision. The last ten revisions and their accepted preview links are retained. Each user can keep 50 layouts and 50 previews.

Choose an interval in the toolbar or set `"timeframe": "15min"` in the layout JSON. Panes inherit that interval. Click the interval beside a pane’s ticker to see the bar providers and freshness, choose a different interval or return to **Follow layout**. Each study and drawing uses its pane’s bars. History panels act on the default interval and need one price or breakout pane on `$symbol` that follows the layout. **Save layout** keeps the change. **Reset** restores the saved settings. Layouts default to daily bars. Pattern explorer uses daily bars. Big moves, Drawdown replay and Squeeze replay count bars at the chosen interval. On US equities, 1m through 1H charts shade premarket in amber, after hours in blue and overnight in violet when the feed supplies those bars. Hover a candle to see its session.

- **Volume map** estimates volume by spreading each candle’s volume over its high-low range. The busiest price band is the POC. From there, the value area expands toward the heavier neighboring band until it contains at least 70% of volume. Choose the visible window or the prior regular session on intraday charts.
- **Opening range** supports 1m, 5m, 15m and 30m bars. It marks the first 5, 15, 30 or 60 minutes in blue. The window must contain whole bars. Switching to coarser bars raises a shorter window to one bar. Orange shows regular-session VWAP using typical price. Dashed lines show the previous high, low and close when in view. Select a row to revisit that session. RVOL compares the opening window with up to 20 prior matching windows.
- **Squeeze replay** marks a squeeze when the 20-bar Bollinger bands (two standard deviations) fit inside a channel of 1.5 times the mean true range around the same average. Select a release to inspect momentum and subsequent returns. A dash means the horizon hasn’t elapsed.

Click a study’s period in the pane header to change its lookback (3–200 bars). Click the comparison ticker to search for a benchmark. In the built-in layouts, this updates all comparisons and the matching price pane together. In a personal layout, it changes only that pane. Choose **Edit and save** to keep a personal copy of a built-in layout.

Market View loads the symbols used by the layout and fetches earlier bars as you pan left. Each symbol keeps its own bars. Pair studies match trading dates on daily charts and timestamps on intraday charts. Intraday layouts spanning time zones use UTC. A price pane can include moving averages and a drawing program. RSI runs in its own pane. The single chart keeps its manual drawing and annotation tools.

Layouts with a `price` or `breakout` pane open in **Auto**. Market View uses candle spacing and the right margin to choose how many bars fit in the narrowest column, up to the layout’s `sessions` limit. Drag any native pane to pan through loaded history. Use the wheel or pinch to zoom. **Latest** restores the last selected range. Daily presets cover **1M**, **3M** or **6M**. Intraday presets show **50**, **100** or **200** bars. Choose **Auto** to follow pane width again.

Drag the divider between rows to resize them, or focus it and use the up and down arrow keys. Charts side by side share a height. Your browser remembers the split for each layout across symbols. Double-click a divider or press Enter on it to restore the default heights.

**Sync** links crosshairs by time. Pan and zoom move together within each interval. Turn Sync off to inspect panes independently. Range buttons and **Latest** apply to the active pane’s interval. Your browser remembers one Sync setting per layout and a separate range preset for each interval within it.

### HTML panels in Market View

Open `/market?symbol=GOOGL&layout=pattern-explorer`. Select 10, 20 or 40 sessions in **Similar periods**, then choose a date to show the historical pattern and the next ten sessions on the main chart. The return on each button is the change over those ten sessions. The panel compares relative closing-price paths ending at zero by squared distance and keeps up to five non-overlapping periods. **Monthly returns** uses the previous month’s final close as its base. Select a month to inspect its daily candles. Gray candles show earlier context when space allows. You can pan back through history up to the selected end date. Choose **Latest** to return to the current range.

**Big moves** ranks the five largest absolute close-to-close moves over the last 252 sessions. Each row shows volume divided by the previous 20 sessions’ average and the return five sessions later, when available. Select a row for the preceding 20 sessions and the following five.

**Drawdown replay** lists the current decline first, followed by the deepest completed declines in the loaded history. Each row counts sessions from a closing high to the lowest close, then from that low to the first close back at or above the high. Select a row to see the peak and trough marked on the price chart.

The [sample layout](../../web/src/packs/finance/marketLayouts/pattern.json) adds one or two installed panel IDs alongside a price or breakout chart following `$symbol`. Each panel runs in an isolated iframe. Market View supplies up to seven years of daily closes for the selected ticker and accepts a range selection from that panel. No extra data calls or workspace grants are needed. Chart captures include panel images when the frames respond. The standalone editor supports native studies only.

## Standalone development harness

Run these commands from this folder with Node 22 or newer. Open the HTML path printed by the first command.

```sh
node layouts.mjs demo
node --test model.test.mjs
```

- Open **Market regime**. Change the ticker and watch the left panes update while the SPY panes stay pinned. Move across a chart to inspect all four panes at the same session.
- Open **Breakout radar**. Drag the date slider or use **Next bar** to recompute the channel, relative return and relative volume. **Study formulas** explains the calculations.
- Choose **Preview layout** on the sample agent draft. Edit a benchmark, change the arrangement, add a pane or paste a layout into **Edit JSON**. Publish, set a default, then edit again and restore the prior revision.

## Offline viewer commands

The example command accepts the same JSON as the viewer. Run the examples from this folder. From another directory, pass absolute paths to both `layouts.mjs` and the input JSON file. Relative paths start in your working directory. Each command below uses a local prototype library, separate from the demo.

```sh
node layouts.mjs preview pairs.json
node layouts.mjs publish pairs.json
node layouts.mjs list
node layouts.mjs get "Peer divergence"
```

Preview writes a standalone preview file. Publish adds a named layout to the user's market-view.html. Use `node layouts.mjs update pairs.json` after editing the file to publish a new version under the same name. The CLI rejects duplicate names on publish and unknown names on update. Run one writer at a time.

The default directory is `~/.langalpha-layout-prototype`. Set `MARKET_LAYOUTS_HOME` to try a separate library. Generated files embed the definitions and viewer code. Deleting the original inputs has no effect on them.

## Try the running stack

With the development backend and Vite frontend running, run these commands from this folder. Use a fresh directory for this test library.

```sh
export MARKET_LAYOUTS_HOME="$PWD/../../web/.local/market-test"
node layouts.mjs demo --stack
node layouts.mjs publish regime.json --stack
```

Open `/.local/market-test/market-view.html` on the local frontend, or `/.local/market-test/demo.html` for the editor walkthrough. These pages need the Vite server. Each page load fetches daily bars for the seven US tickers through the app's bar loader. Replay starts at the newest common session. Missing data or fewer than 230 common sessions stops rendering. There is no intraday streaming. Keep passing `--stack` when publishing revisions.

For a sandbox test, copy this example folder and `web/src/packs/finance/marketLayouts/model.mjs` to the agent's computer, preserving their relative paths. Have the agent run the publish command there. Transfer the JSON from `node layouts.mjs get "Market regime"` to the development machine as `transferred.json`. Run `node layouts.mjs update transferred.json --stack` there to revise the copy you published above. Only transfer the data. The local viewer supplies its own executable code.

## Offline layout contract

Use the sample JSON files for the exact structure. Choose stack or grid and 21, 63 or 126 sessions. A layout has one to four panes. Grid collapses to a stack on narrow screens. Each pane follows `$symbol` or pins one of the seven sample tickers. A benchmark always pins a ticker.

| Study | Period in sessions | Benchmark |
| --- | --- | --- |
| price, drawdown | — | — |
| breakout, volume, volatility | 3–100 | — |
| index | — | Required |
| strength, correlation | 3–100 | Required |

The schema rejects extra fields and arbitrary scripts. The renderer owns the data and calculations. For production, a saved layout would need a stable ID and revision in an authenticated user library.

## Limits

The sample draft is a prepared example. The viewer does not call a model. Publishing from the viewer saves to browser storage for that edition when available, or to the session in restricted viewers. CLI publications create fresh editions and do not read browser storage. Use **Export JSON** to transfer one layout back to the CLI. Sync between computers is manual. The standalone viewer and Market View share the layout format and study calculations. The offline viewer supports a subset of the app schema. Its files are separate from the account library.
