/**
 * What the chart already draws (its RSI pane, its moving averages, its
 * volume, another RSI pane), so a layer's copy of it is folded in or skipped
 * rather than drawn twice. Each call is a note in the render report.
 */

import type { ChartLayer, LayerSeries } from '../../types/chartLayer';
import { BUILTIN_RSI, paneKeyOf } from './chartPlan';
import { seriesRuns, snapSeriesData, type SnappedPoint } from './seriesData';
import type { TimeGrid } from './timeGrid';

/** What the chart draws on its own, so a layer does not draw it a second time. */
export interface BuiltinIndicators {
  /** Period of the built-in RSI pane, or null when it is not showing. */
  rsiPeriod: number | null;
  /** Periods of the simple moving averages on price. */
  maPeriods: readonly number[];
  /** The volume histogram along the price pane's floor. */
  volume: boolean;
}

/** The period an RSI series or pane title names: "RSI 14", "RSI(14)", "RSI" (14, the convention). */
export function rsiPeriodOf(title: string | null | undefined): number | null {
  const m = (title ?? '').match(/^\s*RSI\s*\(?\s*(\d{1,3})?\s*\)?\s*$/i);
  if (!m) return null;
  return m[1] ? Number(m[1]) : 14;
}

/** The period a simple moving average's title names ("SMA 20", "MA20", "MA (50)"); an EMA is not one. */
export function smaPeriodOf(title: string | null | undefined): number | null {
  const m = (title ?? '').match(/^\s*S?MA\s*[-(]?\s*(\d{1,3})\s*\)?\s*$/i);
  return m ? Number(m[1]) : null;
}

function isVolumeTitle(title: string | null | undefined): boolean {
  return /^\s*vol(?:ume)?\s*$/i.test(title ?? '');
}

/** The pane an RSI period is drawn in; a layer that opens it for another layer uses its title and height. */
export interface RsiHost {
  key: string;
  title: string;
  height?: number | null;
  /** The runs its line draws: a copy still shows the rest. */
  runs: readonly SnappedPoint[][];
}

export interface BuiltinPlan {
  /** Layer panes drawn into an RSI pane already there instead of one of their own. */
  intoRsi: Map<string, RsiHost>;
  /** Layer panes not drawn at all (a volume pane beside the chart's own volume). */
  dropPanes: Set<string>;
  /** Layer series the chart already draws. */
  skipSeries: Set<string>;
  /** RSI lines another layer's line shows, by the runs it draws; each is drawn only outside them. */
  shownBy: Map<string, RsiHost['runs']>;
  notes: string[];
}

/** A layer pane that shows RSI of one period, or of several when one is the built-in's. */
interface RsiPane {
  period: number;
  /** Its lines another pane of that period already shows. */
  copies: LayerSeries[];
  /** Whether the rest of it reads on RSI's 0 to 100 scale. */
  fits: boolean;
}

function rsiPaneOf(layer: ChartLayer, pane: ChartLayer['panes'][number], builtins: BuiltinIndicators): RsiPane | null {
  const filled = new Set(layer.fills.flatMap((f) => [f.a, f.b]));
  const inPane = layer.series.filter((s) => s.pane === pane.id);
  const titled = rsiPeriodOf(pane.title);
  // A line named only "RSI" is of the period its pane names.
  const periodOf = (s: LayerSeries) => (/^\s*RSI\s*$/i.test(s.title) ? titled : null) ?? rsiPeriodOf(s.title);
  const named = new Set(inPane.map(periodOf).filter((p): p is number => p != null));
  // A pane that compares periods stays whole, unless the chart itself draws one of them.
  const period = named.size > 1 ? builtins.rsiPeriod : [...named][0] ?? titled;
  if (period == null || (named.size && !named.has(period))) return null;
  const copies = inPane.filter((s) => s.type !== 'histogram' && !filled.has(s.id) && periodOf(s) === period);
  if (!copies.length && titled !== period) return null;
  const rest = inPane.filter((s) => !copies.includes(s));
  const fits = rest.every((s) => s.data.every((pt) => !Number.isFinite(pt.value) || (pt.value >= 0 && pt.value <= 100)));
  return { period, copies, fits };
}

/**
 * The pane each RSI period is drawn in, for the layers on one chart: the
 * built-in's, else that of the layer whose RSI runs latest on the grid, since
 * a layer holds the bars it was published with.
 */
export function rsiHosts(
  layers: readonly { layer_id: string; layer: ChartLayer }[], builtins: BuiltinIndicators, grid: TimeGrid,
): Map<number, RsiHost> {
  const hosts = new Map<number, RsiHost & { end: number }>();
  if (builtins.rsiPeriod != null) hosts.set(builtins.rsiPeriod, { key: BUILTIN_RSI, title: '', runs: [], end: Infinity });
  for (const { layer_id, layer } of layers) {
    for (const pane of layer.panes) {
      const rsi = rsiPaneOf(layer, pane, builtins);
      if (!rsi?.fits) continue;
      for (const s of rsi.copies) {
        const points = snapSeriesData(grid, s.data);
        if (!points.length) continue;
        const end = points[points.length - 1].time;
        if (end <= (hosts.get(rsi.period)?.end ?? -Infinity)) continue;
        hosts.set(rsi.period, {
          key: paneKeyOf(layer_id, pane.id)!, height: pane.height, runs: seriesRuns(s, points, grid), end,
          // As the layer names the pane where it opens it itself: by the first series with a point to draw.
          title: pane.title || layer.series.find((x) => x.pane === pane.id && snapSeriesData(grid, x.data).length)!.title,
        });
      }
    }
  }
  return hosts;
}

/**
 * Which parts of a layer the chart already shows. Only an evident duplicate
 * counts: the same indicator under its usual name with the built-in's period
 * (RSI 14 beside the chart's RSI (14), SMA 20 beside MA20, a Volume histogram).
 * An EMA, an RSI of another period, or a series a fill needs is drawn as given.
 * A layer pane that merges into an RSI pane (`hosts`, from `rsiHosts`) keeps
 * its other series and its levels there, provided they share RSI's scale.
 */
export function planBuiltinDuplicates(
  { layer_id, layer }: { layer_id: string; layer: ChartLayer }, builtins: BuiltinIndicators, hosts: ReadonlyMap<number, RsiHost>,
): BuiltinPlan {
  const plan: BuiltinPlan = { intoRsi: new Map(), dropPanes: new Set(), skipSeries: new Set(), shownBy: new Map(), notes: [] };
  const series = layer.series;
  const filled = new Set(layer.fills.flatMap((f) => [f.a, f.b]));
  for (const pane of layer.panes) {
    const inPane = series.filter((s) => s.pane === pane.id);
    if (!inPane.length) continue;
    const title = pane.title || inPane[0].title;
    if (builtins.volume && inPane.every((s) => s.type === 'histogram' && isVolumeTitle(s.title) && !filled.has(s.id))) {
      plan.dropPanes.add(pane.id);
      for (const s of inPane) plan.skipSeries.add(s.id);
      plan.notes.push(`layer pane '${title}' not drawn: the chart's own volume shows it`);
      continue;
    }
    const rsi = rsiPaneOf(layer, pane, builtins);
    const host = rsi?.fits && hosts.get(rsi.period);
    if (!host || host.key === paneKeyOf(layer_id, pane.id)) continue;
    plan.intoRsi.set(pane.id, host);
    for (const s of rsi.copies) {
      if (host.key === BUILTIN_RSI) plan.skipSeries.add(s.id);
      else plan.shownBy.set(s.id, host.runs);
    }
    plan.notes.push(
      `layer pane '${title}' merged into ${host.key === BUILTIN_RSI ? 'built-in' : 'another'} RSI (${rsi.period})` +
        (rsi.copies.length ? `; its ${rsi.copies.map((s) => `'${s.title}'`).join(', ')} not drawn twice` : ''),
    );
  }
  for (const s of series) {
    if ((s.pane || 'price') !== 'price' || filled.has(s.id)) continue;
    const ma = s.type === 'line' ? smaPeriodOf(s.title) : null;
    if (ma != null && builtins.maPeriods.includes(ma)) {
      plan.skipSeries.add(s.id);
      plan.notes.push(`layer series '${s.title}' not drawn: built-in MA${ma} shows it`);
    } else if (s.type === 'histogram' && builtins.volume && isVolumeTitle(s.title)) {
      plan.skipSeries.add(s.id);
      plan.notes.push(`layer series '${s.title}' not drawn: the chart's own volume shows it`);
    }
  }
  return plan;
}
