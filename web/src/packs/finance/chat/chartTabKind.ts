import * as z from 'zod/mini';
import { CandlestickChart } from 'lucide-react';
import { INTERVALS } from '@/lib/bars/chartConstants';
import { chartIdFor } from '@/lib/bars/chartId';
import { readTypedTicker } from '@/lib/marketUtils';
import { userLocalStorage } from '@/lib/userStorage';
import { isValidUuid } from '@/pages/ChatAgent/utils/uuid';
import type { PackTabKind } from '@/packs/slots/filePanel';

/**
 * What a chart tab shows. The symbol is the identity; the interval is where
 * it is looked at. `workspaceId` is whose annotations the chart draws, when an
 * artifact named one other than the panel's; absent, the panel's own.
 */
export interface ChartSpec {
  layoutId?: string;
  symbol: string;
  timeframe: string;
  workspaceId?: string;
}

/** What a chart is asked for with; `comment` is one of its comments to bring forward, as a file's. */
export interface ChartAsk {
  layoutId?: string;
  symbol: string;
  timeframe?: string;
  workspaceId?: string;
  comment?: string | null;
}

const DEFAULT_TIMEFRAME = '1day';

/** The intervals the chart toolbar can actually show and request bars for. */
const INTERVAL_KEYS = new Set(INTERVALS.map(({ key }) => key));

const storedChart = z.object({
  layoutId: z.optional(z.string()),
  // A tab whose symbol is not a ticker is dropped like any other entry this
  // build cannot read; a blank one would open every request on a blank name.
  symbol: z.pipe(
    z.string(),
    z.transform((v, ctx) => {
      const ticker = readTypedTicker(v);
      if (!ticker) { ctx.issues.push({ code: 'custom', message: 'not a ticker', input: v }); return z.NEVER; }
      return ticker;
    }),
  ),
  // An interval this build does not carry has no toolbar label and asks the
  // bars endpoint for a bucket it does not serve, so a restored tab would
  // come back blank rather than on the daily view.
  timeframe: z.catch(z.string().check(z.refine((v) => INTERVAL_KEYS.has(v))), DEFAULT_TIMEFRAME),
  // A workspace gone or never an id would be asked for on every open.
  workspaceId: z.catch(z.optional(z.string().check(z.refine(isValidUuid))), undefined),
});

/** A broad index, for a chart opened before any symbol has been asked for. */
export const DEFAULT_CHART_SYMBOL = 'SPY';

/** Per workspace, like the strip: the last chart looked at is about that workspace's companies. */
export function lastChartStorageKey(workspaceId: string): string {
  return `filePanel.lastChart.${workspaceId}`;
}

/**
 * What a chart opened with no symbol shows: the last one looked at in this
 * workspace, else the default. Charts are switched in place, so the first
 * frame only has to be something worth looking at while the ticker is typed.
 * A strip that is not stored reads nothing, the same as it writes nothing.
 */
export function lastChartSymbol(workspaceId: string, { persist = true }: { persist?: boolean } = {}): string {
  if (!persist || !workspaceId) return DEFAULT_CHART_SYMBOL;
  try {
    return readTypedTicker(userLocalStorage.getItem(lastChartStorageKey(workspaceId)) ?? '') ?? DEFAULT_CHART_SYMBOL;
  } catch {
    return DEFAULT_CHART_SYMBOL;
  }
}

function rememberChartSymbol(workspaceId: string, symbol: string): void {
  if (!workspaceId) return;
  try { userLocalStorage.setItem(lastChartStorageKey(workspaceId), symbol); } catch { /* not worth failing over */ }
}

/**
 * The ticker as a tab knows it, or null for anything the stored schema would
 * drop on reload, so a tab and its restored copy never disagree.
 */
export function chartTicker(symbol: unknown): string | null {
  return typeof symbol === 'string' ? readTypedTicker(symbol) : null;
}

/**
 * A live market chart in the file panel, one tab per symbol: asking for GOOGL
 * again comes back to the GOOGL tab. A re-open that names an interval moves
 * the chart there; one that does not leaves the tab on whatever interval it
 * was last looked at on. The workspace is the ask's each time, so the tab
 * draws the annotations the card that opened it was about.
 */
export const chartTabKind: PackTabKind<ChartSpec, ChartAsk> = {
  parse(stored) {
    const parsed = storedChart.safeParse(stored);
    return parsed.success ? parsed.data : null;
  },
  store: (spec) => ({ ...spec }),
  id: (spec) => spec.symbol,
  viewOf: (ask) => chartTicker(ask.symbol),
  open: (ask, existing) => ({
    symbol: chartTicker(ask.symbol) ?? ask.symbol,
    timeframe: ask.timeframe ?? existing?.timeframe ?? DEFAULT_TIMEFRAME,
    ...(ask.workspaceId && { workspaceId: ask.workspaceId }),
    ...(ask.layoutId ? { layoutId: ask.layoutId }
      : existing?.layoutId && !ask.timeframe && !ask.comment ? { layoutId: existing.layoutId } : {}),
  }),
  focusOf(ask) {
    const chart = ask.comment ? chartIdFor(ask.symbol, ask.timeframe) : null;
    return chart && ask.comment ? { kind: 'chart', path: chart, commentId: ask.comment } : null;
  },
  picked: (view, workspaceId) => rememberChartSymbol(workspaceId, view),
  label: (spec, t) => ({ name: spec.symbol, detail: `${t('filePanel:chartTab')} · ${spec.layoutId ? t('marketView:layouts.picker') : spec.timeframe}` }),
  icon: CandlestickChart,
};
