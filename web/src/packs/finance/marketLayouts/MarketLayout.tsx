import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, Link2, Unlink2, LoaderCircle } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { normalizeTimeframe, type Timeframe } from '@/lib/bars/chartId';
import { timezoneForSymbol, INTERVALS, INTERVAL_LABEL, RANGE_CHANGE_DEBOUNCE_MS, SCROLL_LOAD_THRESHOLD } from '@/lib/bars';
import { useLayoutNavigation, useLayoutSelection } from './useLayoutNavigation';
import { useRegisterChartView } from '@/components/chart/chartComposer';
import type { ChartView, LayoutWindow } from '@/pages/MarketView/types/chartView';
import { utcMsToChartSec } from '@/lib/utils';
import { displayStyle } from './priceDisplay';
import { mediumTime } from '@/lib/format';
import { logicalRangeForTimes } from '@/pages/MarketView/utils/chartView';
import { useLocale } from '@/hooks/useLocale';
import { listenForCapture } from './captureLayout';
import { useTheme } from '@/contexts/ThemeContext';
import { day, isCandlePane, lastSession, paneSeries, paneContext } from './paneSeries';
import type { Entry } from './library';
import { userLocalStorage } from '@/lib/userStorage';
import { dailyIndex, layoutFrame, monthWindow, resolveSelection, selectionFrame, windowTime } from './layoutFrame';
import { HistoryPanel, type Selection } from './HistoryPanel';
import type { PriceStyle, Layout } from './model.mjs';
import { useLayoutBars, type LayoutFeed } from './useLayoutBars';
import { axisWidth, LayoutPane } from './LayoutPane';

// Keep the stored identifiers for existing month presets.
const barRanges = [50, 100, 200];
const ranges = [[21, 1], [63, 3], [126, 6]] as const;

interface Props {
  feed?: LayoutFeed;
  onTimeframe?: (timeframe: Timeframe) => void;
  onStyle?: (index: number, style: PriceStyle) => void;
  snapshot?: Partial<LayoutWindow>;
  identity: string;
  viewId?: string;
  entry?: Entry;
  preview: ReactNode;
  contextRef: RefObject<(() => string) | null>;
  layout: Layout;
  symbol: string;
  lead?: ReactNode;
  trail: ReactNode;
  stats?: ReactNode;
  captureRef: RefObject<HTMLDivElement | null>;
}

export function LayoutToolbar({ lead, trail }: Pick<Props, 'lead' | 'trail'>) {
  return (
    <div className="chart-tools rule-b">
      {lead && <div className="chart-toolbar-lead">{lead}</div>}
      <div className="chart-tools-right"><div className="chart-toolbar-trail">{trail}</div></div>
    </div>
  );
}

export function MarketLayout(props: Props) {
  const { snapshot, lead, trail, preview, stats, entry, layout, onTimeframe } = props;
  const timeframe = layout.timeframe ?? '1day';
  const dailyOnly = layout.panels?.some(panel => typeof panel === 'string');
  const { t } = useTranslation();
  return (
    <div className="market-chart-container chart--c2 multi-chart">
      {!snapshot && <LayoutToolbar lead={lead} trail={<>
        {dailyOnly ? <span className="text-xs" title={t('marketView:layouts.dailyOnly')}>1D</span> :
          <DropdownMenu>
            <DropdownMenuTrigger className="layout-sync tap-target" disabled={!onTimeframe}
              aria-label={t('marketView:layouts.interval', { interval: INTERVAL_LABEL[timeframe] })}>
              {INTERVAL_LABEL[timeframe]} <ChevronDown size={12} />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="start" className="min-w-24">
              <DropdownMenuRadioGroup value={timeframe} onValueChange={value => onTimeframe?.(normalizeTimeframe(value))}>
                {INTERVALS.map(({ key, label }) =>
                  <DropdownMenuRadioItem key={key} value={key} className="pointer-coarse:min-h-11">{label}</DropdownMenuRadioItem>)}
              </DropdownMenuRadioGroup>
            </DropdownMenuContent>
          </DropdownMenu>}
        {trail}
      </>} />}
      {preview}
      {stats && <div className="chart-subrow rule-b"><small>{t('marketView:layouts.latestQuote')}</small>{stats}</div>}
      <LayoutCharts key={JSON.stringify([entry?.updated_at, timeframe])} {...props} />
    </div>
  );
}

function LayoutCharts({ onStyle, snapshot, feed, layout, symbol, captureRef, identity, viewId, entry, contextRef }: Props) {
  const { t } = useTranslation();
  const { theme } = useTheme();
  const locale = useLocale() === 'zh-CN' ? 'zh-CN' : 'en-US';
  const timeframe = layout.timeframe ?? '1day';
  const intraday = timeframe !== '1day';
  const displayed = useMemo(() => layout.panes.map(pane => displayStyle(pane, timeframe)), [layout.panes, timeframe]);
  const profiles = displayed.some(pane => pane.candle === 'volume-profile');
  const hasCandles = layout.panes.some(isCandlePane);
  const rangeKey = 'market-chart:range:' + identity + (intraday ? ':' + timeframe : '');
  const [range, setRange] = useState<number | null>(() => {
    const saved = Number(userLocalStorage.getItem(rangeKey));
    return (intraday ? barRanges.includes(saved) : ranges.some(([n]) => n === saved)) ? saved : null;
  });
  function chooseRange(n: number | null) {
    selectPeriod(null);
    setRange(n);
    userLocalStorage.setItem(rangeKey, String(n ?? 'auto'));
  }
  const [plotWidth, setPlotWidth] = useState(0);
  const { history, error, checked, stale, panelBars, timezone, prepended, loadOlder, loadingOlder, olderFailed, hasOlder } =
    useLayoutBars(layout, symbol, feed, snapshot?.windows);
  const available = history?.dates.length ?? 0;
  const [clicked, setSelection] = useLayoutSelection(JSON.stringify([identity, entry?.updated_at, symbol, timeframe]));
  const replay = snapshot?.selection;
  const panel = layout.panels?.find(p => (typeof p === 'string' ? p : p.id) === replay?.panel);
  const selection = useMemo(() => {
    const requested = clicked ?? (panel && replay
      ? { ...replay, panel: typeof panel === 'string' ? panel : panel.id } : null);
    return resolveSelection(requested, panelBars);
  }, [clicked, panel, replay, panelBars]);
  const container = useRef<HTMLDivElement>(null);
  // Store dates, not offsets. A refresh can roll the history window forward.
  const start = selection ? history?.dates.indexOf(selection.from) ?? -1 : -1;
  const stop = selection ? history?.dates.indexOf(selection.to) ?? -1 : -1;
  const first = selection ? panelBars?.findIndex(b => b.time === selection.from) ?? -1 : -1;
  const last = selection ? panelBars?.findIndex(b => b.time === selection.to) ?? -1 : -1;
  const historical = start >= 0 && stop >= start && first >= 0 && last >= first;
  const rule = historical && selection ? layout.onSelect?.[selection.panel] : undefined;
  const frame = rule && panelBars && history &&
    selectionFrame(rule, first, last, panelBars, history.dates, plotWidth, profiles);
  const end = frame ? frame.to + 1 : historical ? stop + 1 : history?.dates.length ?? 0;
  const ready = available > 0;
  useLayoutEffect(() => {
    // The first cell is always a narrow column, even when an odd final
    // pane spans both columns. Resize the entire linked group together.
    const cell = captureRef.current?.querySelector('.layout-pane');
    if (!cell || !hasCandles) return;
    const measure = () => setPlotWidth(cell.clientWidth - axisWidth);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(cell);
    return () => observer.disconnect();
  }, [captureRef, hasCandles, ready]);
  const presets = useMemo(() => intraday
    ? barRanges.map(id => ({ id, label: String(id), count: Math.min(id, available), limited: available < id }))
    : ranges.map(([id, months]) => ({
      id, label: months + 'M', ...monthWindow(history?.dates ?? [], months),
    })), [history?.dates, intraday, available]);
  const preset = presets.find(p => p.id === range);
  const { count, right } = historical || (!preset && hasCandles)
    ? layoutFrame(plotWidth, historical ? end - start : layout.sessions, end, historical, profiles, timeframe)
    : { count: preset?.count ?? Math.min(layout.sessions, available), right: hasCandles ? 2 : 0 };
  // Beyond a historical selection's cutoff the chart shows whitespace.
  const dates = history?.dates;
  const plottedDates = useMemo(() => dates && end < dates.length ? dates.slice(0, end) : dates, [dates, end]);
  const { linked: sync, toggle, views: liveViews, windows: manualWindows, active, cursor, hover, driverRef, navigate, reset } =
    useLayoutNavigation(layout, plottedDates, frame
      ? { from: frame.from, to: frame.to + 1 }
      : { from: end - count, to: end - 1 + right }, identity);
  const linked = snapshot?.linked ?? sync;
  // Returning to the same dates mid-capture still invalidates the panel pixels.
  useLayoutEffect(() => {
    const root = captureRef.current;
    if (root) root.dataset.navigation = String(Number(root.dataset.navigation ?? 0) + 1);
  }, [captureRef, manualWindows, linked, range, clicked, selection?.from, selection?.to, layout, theme, locale]);
  // ChartKit can also supply a single-chart window. Only that input uses
  // the header ticker's wall clock instead of the layout's UTC axis.
  const replayDates = useMemo(() => intraday && snapshot?.windows && !snapshot.id
    ? plottedDates?.map(t => utcMsToChartSec(t * 1000, timezoneForSymbol(symbol))) : plottedDates,
  [intraday, snapshot, plottedDates, symbol]);
  const views = liveViews.map((live, i) => {
    const view = { ...live, end };
    const slot = linked ? 0 : i;
    const window = snapshot?.windows?.[slot];
    if (clicked || !window || !replayDates?.length) return view;
    const from = dailyIndex(replayDates, window[0]);
    // An ordinary chart encodes its right-hand whitespace as future trading
    // dates. A layout capture carries those slots separately in right[].
    if (!historical && !snapshot?.right && Date.parse(window[1].includes('T') ? window[1] + 'Z' : window[1]) / 1000 > replayDates.at(-1)!) {
      const range = logicalRangeForTimes(replayDates, timeframe, ...window);
      if (range && from >= 0) return { from, to: range.to, manual: true, end };
    }
    const to = dailyIndex(replayDates, window[1]);
    const blank = snapshot?.right?.[slot] ?? 0;
    const last = to + blank;
    if (from < 0 || to < from || last < from) return { ...view, unmatched: true };
    // Keep sessions received since capture out of the saved right gutter.
    const replay = { manual: snapshot?.manual?.[slot] ?? true, end: blank > 0 ? to + 1 : end };
    // The capture stores whole bars even when both edges cut the same bar.
    return last === from ? { from: from - 0.5, to: last + 0.5, ...replay } : { from, to: last, ...replay };
  });
  const readings = views.map((view, i) => {
    if (!history || !ready) return null;
    const at = (n: number) => history.dates[Math.min(view.end - 1, Math.max(0, n))];
    const from = at(Math.ceil(view.from));
    const through = at(Math.floor(view.to));
    const inspected = cursor && (linked || cursor.index === i) ? cursor.time : undefined;
    const limit = historical && !view.manual && selection ? Math.min(through, selection.to) : through;
    const spec = layout.panes[i];
    const source = history.data[spec.symbol === '$symbol' ? symbol : spec.symbol];
    const peer = spec.benchmark ? history.data[spec.benchmark] : undefined;
    const time = inspected ?? lastSession(source, peer, from, limit, history.dates[view.end - 1], intraday) ?? limit;
    return { from, through, time, source, end: view.end };
  });
  useRegisterChartView(() => {
    const root = captureRef.current;
    if (!root || !ready || !history || snapshot || !viewId) return null;
    const windows: [string, string][] = [];
    for (const reading of readings) {
      if (!reading) return null;
      windows.push([windowTime(reading.from), windowTime(reading.through)]);
    }
    // Dates alone lose the blank space to the right of the most recent candle.
    const right = views.map(view => Math.max(0, view.to - (end - 1)));
    const current = readings[active]!;
    const wallTime = (time: number) => windowTime(intraday ? utcMsToChartSec(time * 1000, timezoneForSymbol(symbol)) : time);
    return { symbol, timeframe, theme, locale, width: root.clientWidth, height: root.clientHeight,
      from: wallTime(current.from), to: wallTime(current.through), layout: { id: viewId, linked, windows, right,
        manual: views.map(v => v.manual), ...(historical && selection && { selection }) } } satisfies ChartView;
  });
  useEffect(() => {
    if (ready && viewId && !snapshot && captureRef.current) return listenForCapture(viewId, captureRef.current);
  }, [captureRef, ready, viewId, snapshot]);
  const manual = views.some(v => v.manual);
  // After a rebuild the visible preset may be far from the left edge while
  // a manual window is still waiting for its first session to reload.
  const oldest = dates?.[0];
  const nearStart = views.some(v => v.manual && v.from <= SCROLL_LOAD_THRESHOLD)
    || (oldest != null && manualWindows.some(w => w && w.first < oldest));
  useEffect(() => {
    if (snapshot || !nearStart || !hasOlder || loadingOlder || olderFailed) return;
    const timer = window.setTimeout(() => void loadOlder(), RANGE_CHANGE_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [snapshot, nearStart, hasOlder, loadingOlder, olderFailed, loadOlder, prepended]);
  const selectPeriod = useCallback((period: Selection | null) => {
    reset();
    setSelection(period);
    if (container.current) container.current.scrollTop = 0;
  }, [reset, setSelection]);
  useLayoutEffect(() => {
    // Read at send time. Panning doesn't serialize context or rerender chat.
    contextRef.current = () => {
      const panes = displayed.map((spec, index) => {
        const ticker = spec.symbol === '$symbol' ? symbol : spec.symbol;
        const reading = readings[index];
        if (!history || !reading) return { error: 'data unavailable' };
        const { time, from, through } = reading;
        const peer = spec.benchmark ? history.data[spec.benchmark] : undefined;
        const series = paneSeries(spec, ticker, history.data[ticker], peer, history.dates[reading.end - 1], from, intraday);
        return paneContext(spec, ticker, series, from, through, time, timezone);
      });
      let period;
      if (history && historical && selection) {
        const series = history.data[symbol];
        const monthly = selection.panel === 'monthly-returns';
        const match = selection.panel === 'similar-periods';
        const first = series.findIndex(b => b.time === selection.from);
        const last = series.findIndex(b => b.time === selection.to);
        const base = monthly ? first - 1 : match ? last - 10 : first;
        if (first >= 0 && last >= first) period = {
          panel: selection.panel, from: day(series[first].tradeDay ?? selection.from, undefined, timezone), to: day(series[last].tradeDay ?? selection.to, undefined, timezone),
          close: series[last].close,
          measure: monthly ? 'month return' : match ? 'historical following 10 sessions' : 'close-to-close return',
          returnPct: base >= 0 && series[base].close !== 0 ? 100 * (series[last].close / series[base].close - 1) : undefined };
      }
      return JSON.stringify({ id: identity, timeframe, timezone, revision: entry?.revision,
        ...(entry?.revision === 0 && { target_id: entry.target_id, base_revision: entry.base_revision, updated_at: entry.updated_at }),
        activePane: active + 1, linked, stale, arrangement: layout.arrangement,
        sessions: layout.sessions, panels: layout.panels?.map(p => typeof p === 'string' ? p : { id: p.id, title: p.title }),
        onSelect: layout.onSelect, panes, selectedPeriod: period });
    };
    return () => { contextRef.current = null; };
  }, [contextRef, identity, entry, active, layout, displayed, symbol, history, ready, readings, historical, selection, linked, stale, intraday, timeframe, timezone]);
  const reading = readings[cursor?.index ?? active];
  const latest = () => selectPeriod(null);
  const grid = layout.arrangement === 'grid' && layout.panes.length > 1;
  return (
    <>
      <div className="layout-viewport" ref={captureRef}
        data-version={entry && (entry.layout === layout
          ? `${entry.id} revision ${entry.revision} updated_at ${entry.updated_at}` : 'Unsaved local edits')}
        data-selection={historical && selection ? selection.panel : undefined}
        data-unmatched-window={views.some(v => 'unmatched' in v) || undefined}>
      {history && ready ? (
        <div ref={container} className={layout.panels ? 'history-split' : 'layout-fill'}>
          <div className={grid ? 'layout-panes layout-grid' : 'layout-panes'}>
            {displayed.map((spec, index) => (spec.symbol === '$symbol' ? symbol : spec.symbol) === spec.benchmark
              ? <section key={index} className="layout-pane items-center justify-center text-xs">
                {spec.benchmark} · {t('marketView:layouts.sameTicker')}
              </section> : (
              <LayoutPane timeframe={timeframe} timezone={timezone} preferredStyle={layout.panes[index]} key={index} selected={symbol} spec={spec} onStyle={onStyle}
                follower={linked && !!cursor && cursor.index !== index}
                inspecting={!!cursor && (linked || cursor.index === index)}
                index={index} view={views[index]} driverRef={driverRef} onNavigate={navigate}
                focus={historical ? selection! : undefined} rule={rule}
                end={views[index].end} onLatest={historical && index === layout.panes.findIndex(p => isCandlePane(p) && p.symbol === '$symbol') ? latest : undefined} history={history} cursor={readings[index]?.time ?? null} onHover={hover} />
            ))}
          </div>
          {!!panelBars?.length && layout.panels?.map(panel => {
            const id = typeof panel === 'string' ? panel : panel.id;
            // A custom frame matches actions by date. Keep its accepted filter
            // while a rebuild temporarily omits a selected endpoint.
            const keepSelection = historical || typeof panel === 'object';
            return <HistoryPanel timezone={timezone} key={id} panel={panel} symbol={symbol} bars={panelBars}
              selection={keepSelection && selection?.panel === id ? selection : null} onSelect={selectPeriod} />;
          })}
        </div>
      ) : (
        <div data-layout-failed={!!(error || history)} role="status" className="flex flex-1 items-center justify-center p-4 text-sm">
          {error ? t('marketView:layouts.error', { symbol: error })
            : history ? t('marketView:layouts.short') : t('marketView:layouts.loading')}
        </div>
      )}
      </div>
      {!snapshot && <div className="chart-bottom-bar rule-t">
        <div className="chart-range-selector">
          {(hasCandles || intraday) && <button type="button"
            className={!manual && !historical && range === null ? 'range-btn range-btn-active' : 'range-btn'}
            aria-pressed={!manual && !historical && range === null} onClick={() => chooseRange(null)}>
            {t('marketView:layouts.auto')}
          </button>}
          {presets.map(({ id: n, label, limited }) => <button key={n} type="button" disabled={limited}
            className={!manual && !historical && n === range ? 'range-btn range-btn-active' : 'range-btn'}
            aria-pressed={!manual && !historical && n === range} onClick={() => chooseRange(n)}>{label}</button>)}
          {manual && !historical && <button type="button" className="history-return tap-target" onClick={latest}
            title={t('marketView:chart.toolScrollLatest')}>↩ {t('marketView:historyPanels.latest')}</button>}
        </div>
        {ready && (preset?.limited ?? (!hasCandles && layout.sessions > available)) && <small>{t('marketView:layouts.limited', { count: available })}</small>}
        {ready && checked > 0 && <small className={stale ? 'layout-stale' : 'layout-checked'}>
          {stale ? t('marketView:layouts.stale') : t('marketView:layouts.updated', { time: mediumTime(checked, locale) })}
        </small>}
        {loadingOlder && <LoaderCircle className="animate-spin" size={13} aria-label={t('marketView:layouts.loading')} />}
        {nearStart && olderFailed && <button className="history-return tap-target" type="button" onClick={() => void loadOlder()}>
          {t('marketView:layouts.retryOlder')}
        </button>}
        {layout.panes.length > 1 && <button type="button" className="layout-sync tap-target" aria-pressed={linked}
          onClick={toggle} title={t('marketView:layouts.syncHint')}>
          {linked ? <Link2 size={14} /> : <Unlink2 size={14} />}
          {t('marketView:layouts.sync')}
        </button>}
        <span className={intraday ? 'layout-date intraday' : 'layout-date'}>{reading && day(reading.time, reading.source, timezone).replace('T', ' ')}{timezone === 'UTC' && ' UTC'}</span>
      </div>}
    </>
  );
}
