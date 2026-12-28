import * as z from 'zod/mini';
import { CandlestickChart } from 'lucide-react';
import { INTERVALS } from '@/lib/bars/chartConstants';
import { chartIdFor } from '@/lib/bars/chartId';
import { readTypedTicker } from '@/lib/marketUtils';
import { userLocalStorage } from '@/lib/userStorage';
import { tabSource } from '@/lib/tabSources';
import { isValidUuid } from '@/pages/ChatAgent/utils/uuid';
import type { PackTabKind } from '@/packs/slots/filePanel';
import { CHART_TAB } from './chartTabName';

/** An account a chart replays: the source that serves it (a pack's `sources`) and its own name for it. */
export interface ChartReplayRef {
  source: string;
  ref: string;
  /** The tab has moved to the feed's interval; from then on the interval is the reader's. */
  opened?: true;
}

/**
 * What a chart tab shows. The symbol is the identity; the interval is where
 * it is looked at. `workspaceId` is whose annotations the chart draws, when an
 * artifact named one other than the panel's; absent, the panel's own.
 * `replay` keeps the tab in a replay of that account until it is left.
 */
export interface ChartSpec {
  layoutId?: string;
  symbol: string;
  timeframe: string;
  workspaceId?: string;
  replay?: ChartReplayRef;
}

/**
 * What a chart is asked for with; `comment` is one of its comments to bring
 * forward, as a file's. `replay` opens the tab replaying an account, on
 * `replay.symbol` when it names one (else `symbol`) and at the feed's own
 * interval once the feed is in.
 */
export interface ChartAsk {
  layoutId?: string;
  symbol: string;
  timeframe?: string;
  workspaceId?: string;
  comment?: string | null;
  replay?: Pick<ChartReplayRef, 'source' | 'ref'> & { symbol?: string };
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
  // A replay this build cannot read reopens as the live chart; so does one
  // whose source no pack in this build serves (`parse`).
  replay: z.catch(z.optional(z.object({
    source: z.string().check(z.minLength(1), z.maxLength(200)),
    ref: z.string().check(z.minLength(1), z.maxLength(500)),
    opened: z.catch(z.optional(z.literal(true)), undefined),
  })), undefined),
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

/** The symbol an ask opens on: its replay's, when it names one. */
function askedSymbol(ask: ChartAsk): string {
  return ask.replay?.symbol ?? ask.symbol;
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
 * draws the annotations the card that opened it was about. A replay is read
 * in its workspace (a ref names an account there), so a plain ask from
 * another workspace leaves it rather than replay that workspace's account of
 * the same name.
 */
export const chartTabKind: PackTabKind<ChartSpec, ChartAsk> = {
  parse(stored) {
    const parsed = storedChart.safeParse(stored);
    if (!parsed.success) return null;
    const { replay, ...live } = parsed.data;
    // Read at restore, after every pack's parts have loaded. A source the
    // server has stopped offering is the feed's to refuse, with its reason.
    // A layout draws no replay; a tab stored with both showed the layout.
    return replay && !live.layoutId && tabSource(CHART_TAB, replay.source) ? { ...live, replay } : live;
  },
  store: (spec) => ({ ...spec }),
  id: (spec) => spec.symbol,
  viewOf: (ask) => chartTicker(askedSymbol(ask)),
  open: (ask, existing, panelWorkspaceId) => {
    // A plain ask that names nothing new leaves a tab in whatever it was showing,
    // a replay included while the workspace stays (absent, on either side, is
    // the panel's own); one for a layout leaves the replay, which a layout does not draw.
    const keeps = !ask.timeframe && !ask.comment;
    const effective = (workspaceId?: string) => workspaceId || panelWorkspaceId || undefined;
    const sameWorkspace = effective(ask.workspaceId) === effective(existing?.workspaceId);
    const replay = ask.replay ? { source: ask.replay.source, ref: ask.replay.ref }
      : keeps && !ask.layoutId && sameWorkspace ? existing?.replay : undefined;
    return {
      symbol: chartTicker(askedSymbol(ask)) ?? askedSymbol(ask),
      timeframe: ask.timeframe ?? existing?.timeframe ?? DEFAULT_TIMEFRAME,
      ...(ask.workspaceId && { workspaceId: ask.workspaceId }),
      // A replay draws on the light chart, never a layout.
      ...(ask.replay ? {} : ask.layoutId ? { layoutId: ask.layoutId }
        : existing?.layoutId && keeps ? { layoutId: existing.layoutId } : {}),
      ...(replay && { replay }),
    };
  },
  sourceOf: (ask) => ask.replay?.source ?? null,
  focusOf(ask) {
    const chart = ask.comment ? chartIdFor(ask.symbol, ask.timeframe) : null;
    return chart && ask.comment ? { kind: 'chart', path: chart, commentId: ask.comment } : null;
  },
  picked: (view, workspaceId) => rememberChartSymbol(workspaceId, view),
  label: (spec, t) => ({
    name: spec.symbol,
    detail: [t('filePanel:chartTab'), spec.layoutId ? t('marketView:layouts.picker') : spec.timeframe, spec.replay && t('marketView:replay.tabDetail')]
      .filter(Boolean).join(' · '),
  }),
  icon: CandlestickChart,
};
