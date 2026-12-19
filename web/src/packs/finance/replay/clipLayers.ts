/**
 * Layers as they stood at a replay's playhead: nothing past `clip` (chart
 * seconds) is drawn. A series keeps its points up to the playhead, a marker
 * shows once its bar has, a regime is cut off there, and a drawing appears
 * once every point it is anchored at has passed, so a trend line or a
 * forecast never shows the bars it was drawn from before they are on screen.
 * Levels and alerts have no time and stay.
 *
 * A non-finite `clip` (no bars yet) shows nothing time-bearing: every layer
 * comes back with empty series data, markers, regimes and drawings.
 *
 * A replay re-clips on every sync, so each layer's times are parsed once
 * (cached per layer object) and cut by binary search. A layer, and a rows
 * array, comes back as the very same object when nothing crossed the playhead.
 */

import type { ChartLayer, LayerTime, StoredChartLayer } from '@/pages/MarketView/types/chartLayer';
import { drawingKind } from '@/pages/MarketView/utils/chartLayer/kinds';
import { layerTimeToSeconds, secondsToLayerTime } from '@/pages/MarketView/utils/chartLayer/timeGrid';

/** Chart seconds of each element in the layer's own order (null: unparseable, never shown), and a sorted copy of the parseable ones. */
interface Times {
  own: (number | null)[];
  sorted: number[];
}

interface RegimeTimes {
  from: (number | null)[];
  to: (number | null)[];
  /** Parseable `from`s ascending, and the largest `to` (Infinity when open-ended) among regimes up to each. */
  froms: number[];
  maxTo: number[];
}

interface Parsed {
  series: Times[];
  markers: Times;
  regimes: RegimeTimes;
  drawings: Times;
}

interface Last {
  clip: number;
  /** Visible counts per collection, in a fixed order. */
  counts: number[];
  open: boolean;
  out: ChartLayer;
}

const parsed = new WeakMap<ChartLayer, Parsed>();
const lastLayer = new WeakMap<ChartLayer, Last>();

function times(own: (number | null)[]): Times {
  return { own, sorted: own.filter((s): s is number => s != null).sort((a, b) => a - b) };
}

function parse(layer: ChartLayer): Parsed {
  const hit = parsed.get(layer);
  if (hit) return hit;
  const rFrom = layer.regimes.map((r) => layerTimeToSeconds(r.from));
  const rTo = layer.regimes.map((r) => layerTimeToSeconds(r.to));
  const order = rFrom
    .map((f, i) => [f, i] as const)
    .filter((e): e is readonly [number, number] => e[0] != null)
    .sort((a, b) => a[0] - b[0]);
  let max = -Infinity;
  const p: Parsed = {
    series: layer.series.map((s) => times(s.data.map((d) => layerTimeToSeconds(d.time)))),
    markers: times(layer.markers.map((m) => layerTimeToSeconds(m.time))),
    regimes: {
      from: rFrom,
      to: rTo,
      froms: order.map((e) => e[0]),
      maxTo: order.map(([, i]) => (max = Math.max(max, rTo[i] ?? Infinity))),
    },
    drawings: times(
      layer.drawings.map((d) => {
        const ts = drawingKind(d.type)?.times(d as never) as (LayerTime | null)[] | undefined;
        if (!ts) return null;
        let latest = -Infinity;
        for (const t of ts) {
          if (t == null) continue;
          const s = layerTimeToSeconds(t);
          if (s == null) return null;
          latest = Math.max(latest, s);
        }
        return latest;
      }),
    ),
  };
  parsed.set(layer, p);
  return p;
}

/** How many of the ascending `xs` are <= `clip`. */
function countUpTo(xs: readonly number[], clip: number): number {
  let lo = 0;
  let hi = xs.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (xs[mid] <= clip) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export function clipLayer(layer: ChartLayer, clipAt: number): ChartLayer {
  const clip = Number.isFinite(clipAt) ? clipAt : -Infinity;
  const p = parse(layer);
  const counts = [
    ...p.series.map((s) => countUpTo(s.sorted, clip)),
    countUpTo(p.markers.sorted, clip),
    countUpTo(p.drawings.sorted, clip),
  ];
  const nRegimes = countUpTo(p.regimes.froms, clip);
  counts.push(nRegimes);
  const open = nRegimes > 0 && p.regimes.maxTo[nRegimes - 1] > clip;

  const prev = lastLayer.get(layer);
  if (
    prev &&
    prev.counts.every((n, i) => n === counts[i]) &&
    ((!prev.open && !open) || prev.clip === clip)
  ) {
    return prev.out;
  }

  const clipTime = open ? secondsToLayerTime(clip, false) : null;
  const seen = (s: number | null): boolean => s != null && s <= clip;
  const out: ChartLayer = {
    ...layer,
    series: layer.series.map((s, i) => ({ ...s, data: s.data.filter((_, j) => seen(p.series[i].own[j])) })),
    markers: layer.markers.filter((_, i) => seen(p.markers.own[i])),
    regimes: layer.regimes
      .filter((_, i) => seen(p.regimes.from[i]))
      .map((r) => {
        const to = layerTimeToSeconds(r.to);
        return seen(to) ? r : { ...r, to: clipTime as LayerTime };
      }),
    drawings: layer.drawings.filter((_, i) => seen(p.drawings.own[i])),
  };
  lastLayer.set(layer, { clip, counts, open, out });
  return out;
}

interface LastRow {
  layer: ChartLayer;
  out: StoredChartLayer;
}

const lastRow = new WeakMap<StoredChartLayer, LastRow>();
const lastRows = new WeakMap<readonly StoredChartLayer[], StoredChartLayer[]>();

/** `rows` with each layer clipped at `clip`; the previous result for these `rows` when no layer changed. */
export function clipLayers(rows: readonly StoredChartLayer[], clip: number): StoredChartLayer[] {
  const out = rows.map((row) => {
    const layer = clipLayer(row.layer, clip);
    const hit = lastRow.get(row);
    if (hit && hit.layer === layer) return hit.out;
    const next = { ...row, layer };
    lastRow.set(row, { layer, out: next });
    return next;
  });
  const prev = lastRows.get(rows);
  if (prev && prev.length === out.length && prev.every((r, i) => r === out[i])) return prev;
  lastRows.set(rows, out);
  return out;
}
