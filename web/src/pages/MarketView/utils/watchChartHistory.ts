import type { IChartApi, LogicalRange } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { fetchEarlierBars, HistoryBasisChanged } from '@/lib/bars/chartDataLoaders';
import type { ValueStore } from '@/lib/valueStore';
import {
  BARS_PER_DAY, RANGE_CHANGE_DEBOUNCE_MS, SCROLL_CHUNK_DAYS, SCROLL_LOAD_THRESHOLD, STAGE2_BACKFILL_DAYS,
} from './chartConstants';
import { constrainHistory, setHistoryPadding } from '@/packs/finance/marketLayouts/shortHistory';

export type HistoryStatus = 'idle' | 'loading' | 'start' | 'failed' | 'rebuild';

/** One loaded series owns the range listener, queued work and in-flight page.
 * A scroll, a longer MA and staged intraday backfill all extend the same prefix. */
export function watchChartHistory({
  symbol, interval, chartTz, priceTreatment, signal, scale, position, bars, prepend, maxPeriod, onStatus,
}: {
  symbol: string;
  interval: string;
  chartTz?: string;
  priceTreatment?: string;
  signal: AbortSignal;
  scale: ReturnType<IChartApi['timeScale']>;
  position: ValueStore<number | null>;
  bars: () => ChartBar[];
  prepend: (data: ChartBar[]) => void;
  maxPeriod: () => number;
  onStatus: (status: HistoryStatus) => void;
}) {
  let status: HistoryStatus = 'idle';
  let pendingMa = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const daysFor = (count: number) => Math.ceil(count * 1.5 / BARS_PER_DAY[interval]);
  const report = (next: HistoryStatus) => {
    status = next;
    onStatus(next);
  };

  async function load(days: number, fullPage: boolean) {
    const before = bars()[0]?.time;
    if (signal.aborted || !before || days <= 0 || status === 'loading') return;
    clearTimeout(timer);
    const atStart = status === 'start';
    report('loading');
    try {
      const page = await fetchEarlierBars(symbol, interval, before, days, { signal, chartTz, priceTreatment });
      if (signal.aborted) return;
      if (page.error) {
        report('failed');
      } else if (!page.data.length) {
        report(fullPage || atStart ? 'start' : 'idle');
      } else {
        const range = scale.getVisibleLogicalRange();
        prepend([...page.data, ...bars()]);
        if (range) {
          const from = range.from + page.data.length;
          if (from >= 0) setHistoryPadding(scale, false);
          scale.setVisibleLogicalRange({ from, to: range.to + page.data.length });
        }
        report('idle');
      }
    } catch (error) {
      if (signal.aborted) return;
      if (error instanceof HistoryBasisChanged) report('rebuild');
      else {
        console.warn('Chart history fetch failed:', error);
        report('failed');
      }
    }
    if (pendingMa) {
      pendingMa = false;
      checkMa();
    }
  }

  function checkMa() {
    const deficit = maxPeriod() - bars().length;
    if (deficit <= 0 || status === 'rebuild' || status === 'failed') return;
    if (status === 'loading') pendingMa = true;
    else void load(daysFor(deficit), false);
  }

  function rangeChanged(range: LogicalRange | null) {
    const x = range ? constrainHistory(scale, range, bars().length) : null;
    if (x === undefined) return;
    position.set(x);
    clearTimeout(timer);
    if (range && range.from <= SCROLL_LOAD_THRESHOLD) {
      timer = setTimeout(() => {
        if (status === 'idle') void load(SCROLL_CHUNK_DAYS[interval], true);
      }, RANGE_CHANGE_DEBOUNCE_MS);
    }
  }

  scale.subscribeVisibleLogicalRangeChange(rangeChanged);
  // setVisibleLogicalRange queues a paint. Read the applied range, not
  // whichever zoom was left on the scale when the initial data arrived.
  const frame = requestAnimationFrame(() => {
    const initial = scale.getVisibleLogicalRange();
    rangeChanged(initial);
    const staged = STAGE2_BACKFILL_DAYS[interval];
    if (staged) void load(staged + daysFor(maxPeriod()), true);
    else if (initial && initial.from <= SCROLL_LOAD_THRESHOLD) void load(SCROLL_CHUNK_DAYS[interval], true);
    else checkMa();
  });
  return {
    checkMa,
    retry: () => void load(Math.max(SCROLL_CHUNK_DAYS[interval], daysFor(maxPeriod() - bars().length)), true),
    dispose() {
      cancelAnimationFrame(frame);
      clearTimeout(timer);
      scale.unsubscribeVisibleLogicalRangeChange(rangeChanged);
    },
  };
}
