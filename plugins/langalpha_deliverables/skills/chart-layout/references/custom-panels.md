# Draw an interactive MarketView panel

Add an object to the layout's `panels` array with three fields. Keep the native price pane on `$symbol` for zoom, pan and the crosshair. A panel can compute its own study, render any graphic and send a selected interval to that chart.

- `id` starts with `custom-` followed by 1–32 lowercase letters, digits or hyphens. Each ID is unique.
- `title` (1–64 characters) appears in a header above your drawing.
- `render` is the **body** of a synchronous JavaScript function (up to 32,000 characters). Write it as a multiline string and use a JSON serializer. It runs on each symbol, size, theme or data change and each state update. A fresh worker has two seconds, no DOM, network, imports or persistence.

Draw directly with `ctx`, a Canvas 2D context already scaled to `width` and `height` in CSS pixels. Use `dark` (boolean), `locale` and `symbol`. `bars` is the selected symbol's history on the layout timeframe, oldest first. Each row has `date` (YYYY-MM-DD or YYYY-MM-DDTHH:mm intraday), `open`, `high`, `low`, `close`, `volume`. Check for short histories and missing volume. Leave space for text on phones and keep marks distinguishable in either theme.

Call `hit({x,y,w,h,label,start,end})` for a clickable rectangle. `label` is a tooltip and accessible name. `start` and `end` are inclusive zero-based indices into bars covering 1–126 bars. Set `onSelect` for this panel ID in the layout to control the surrounding chart. For a toggle or filter, pass `value` in place of the two indices. The next render receives that value as `state` (initially null). Up to 300 hits, numbered in call order. A hit can do both.

Minimal render body for a clickable latest close:

```js
const i = bars.length - 1;
if (i < 0) return;
ctx.fillStyle = dark ? '#eee' : '#222';
ctx.font = 'bold 18px sans-serif';
ctx.fillText(symbol + '  ' + bars[i].close.toFixed(2), 12, 30);
hit({x:0, y:0, w:width, h:44, label:bars[i].date, start:i, end:i});
```

Check both `la layouts snapshot` and `--select custom-your-id:1`. Open the PNGs. Fix blank plots, clipped labels, missing data or misleading scales before publishing. Explain what to click.
