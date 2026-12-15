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
import { resolveLayout, type ResolvedLayout } from './resolveLayout';
import { mediumTime } from '@/lib/format';
import { linkedTime, paneAxis, replayViewport, type Axis } from './paneAxis';
import { PaneInterval } from './PaneInterval';
import { useLocale } from '@/hooks/useLocale';
import { listenForCapture } from './captureLayout';
import { useTheme } from '@/contexts/ThemeContext';
import { day, isCandlePane, lastSession, paneSeries, paneContext } from './paneSeries';
import type { Entry } from './library';
import { userLocalStorage } from '@/lib/userStorage';
import { resolveSelection, windowTime } from './layoutFrame';
import { HistoryPanel, type Selection } from './HistoryPanel';
import type { PriceStyle, Layout } from './model.mjs';
import { usePaneBars, type FeedListener, type LayoutFeed } from './useLayoutBars';
import { axisWidth, LayoutPane } from './LayoutPane';

function Backfill({ axis }: { axis: Axis }) {
  const { loadOlder, hasOlder, loadingOlder, olderFailed, prepended } = axis;
  useEffect(() => {
    if (!hasOlder || loadingOlder || olderFailed) return;
    const timer = window.setTimeout(() => void loadOlder(), RANGE_CHANGE_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [hasOlder, loadingOlder, olderFailed, loadOlder, prepended]);
  return null;
}

interface Props {
  feed?: LayoutFeed;
  onFeeds?: FeedListener;
  onPaneTimeframe?: (index: number, timeframe?: Timeframe) => void;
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
  const plan = useMemo(() => resolveLayout(layout, props.symbol, snapshot), [layout, props.symbol, snapshot]);
  const { shared: timeframe, followsDefault } = plan;
  const dailyOnly = layout.panels?.some(panel => typeof panel === 'string');
  const { t } = useTranslation();
  return (
    <div className="market-chart-container chart--c2 multi-chart">
      {!snapshot && <LayoutToolbar lead={lead} trail={<>
        {!followsDefault ? null : dailyOnly ? <span className="text-xs" title={t('marketView:layouts.dailyOnly')}>1D</span> :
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
      <LayoutCharts plan={plan} key={JSON.stringify([entry?.updated_at, layout.panes.length])} {...props} />
    </div>
  );
}

function LayoutCharts({ plan, onFeeds, onStyle, onPaneTimeframe, snapshot, feed, layout, symbol, captureRef, identity, viewId, entry, contextRef }: Props & { plan: ResolvedLayout }) {
  const { t } = useTranslation();
  const { theme } = useTheme();
  const locale = useLocale() === 'zh-CN' ? 'zh-CN' : 'en-US';
  const groups = usePaneBars(plan, feed, onFeeds);
  const { shared: timeframe, primary, primaryGroup, anchor } = plan;
  const hasCandles = layout.panes.some(isCandlePane);
  const rangeKey = (tf: Timeframe) => 'market-chart:range:' + identity + (tf === '1day' ? '' : ':' + tf);
  const [ranges, setRanges] = useState(() => new Map(INTERVALS.map(({ key }) =>
    [key, Number(userLocalStorage.getItem(rangeKey(normalizeTimeframe(key)))) || null])));
  const [plotWidth, setPlotWidth] = useState(0);
  const { panelBars, timezone } = groups[primaryGroup];
  const ready = groups.some(g => g.history?.dates.length);
  const loading = groups.some(g => !g.history);
  // Snapshot readiness is measured from the DOM, so mount the grid only
  // after the last interval has arrived. Live panes can paint independently.
  const showPanes = snapshot ? ready && !loading : ready || !loading;
  const stale = groups.some(g => g.stale);
  const [clicked, setSelection] = useLayoutSelection(JSON.stringify([identity, entry?.updated_at, symbol, timeframe]));
  const replay = snapshot?.selection;
  const panel = layout.panels?.find(p => (typeof p === 'string' ? p : p.id) === replay?.panel);
  const selection = useMemo(() => {
    const requested = clicked ?? (panel && replay
      ? { ...replay, panel: typeof panel === 'string' ? panel : panel.id } : null);
    return resolveSelection(requested, panelBars);
  }, [clicked, panel, replay, panelBars]);
  const container = useRef<HTMLDivElement>(null);
  const framed = groups.map(g => paneAxis(g, plotWidth, ranges.get(g.timeframe) ?? null,
    g.timeframe === timeframe ? selection : null));
  const axes = plan.panes.map(p => framed[p.group]);
  const { linked: sync, toggle, views: liveViews, windows: manualWindows, active, setActive, cursor, hover, driverRef, navigate, reset } =
    useLayoutNavigation(axes, identity);
  const currentAxis = axes[active];
  const { intraday, range, choice, presets, available } = currentAxis;
  const historical = axes.some(axis => axis.historical);
  const linked = snapshot?.linked ?? sync;
  function chooseRange(n: number | null) {
    const tf = currentAxis.timeframe;
    reset(tf);
    if (tf === timeframe) setSelection(null);
    setRanges(prev => new Map(prev).set(tf, n));
    userLocalStorage.setItem(rangeKey(tf), String(n ?? 'auto'));
  }
  useLayoutEffect(() => {
    // The first cell is always a narrow column, even when an odd final
    // pane spans both columns. Resize the entire linked group together.
    const grid = captureRef.current?.querySelector('.layout-panes');
    if (!grid || !hasCandles) return;
    const measure = () => {
      if (grid.firstElementChild) setPlotWidth(grid.firstElementChild.clientWidth - axisWidth);
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(grid);
    return () => observer.disconnect();
  }, [captureRef, hasCandles, showPanes]);
  // Returning to the same dates mid-capture still invalidates the panel pixels.
  useLayoutEffect(() => {
    const root = captureRef.current;
    if (root) root.dataset.navigation = String(Number(root.dataset.navigation ?? 0) + 1);
  }, [captureRef, manualWindows, linked, ranges, clicked, selection?.from, selection?.to, layout, theme, locale]);
  const views = liveViews.map((live, i) => replayViewport(axes[i], live, symbol,
    clicked && axes[i].timeframe === timeframe ? undefined : plan.panes[i].replay));
  const cursorSeries = (index: number) => {
    const { ticker } = plan.panes[index];
    const axis = axes[index];
    return { symbol: ticker, timeframe: axis.timeframe, bars: axis.history?.data[ticker] ?? [] };
  };
  const readings = views.map((view, i) => {
    const { history, historical, intraday } = axes[i];
    if (!history || !view.end) return null;
    const at = (n: number) => history.dates[Math.min(view.end - 1, Math.max(0, n))];
    const from = at(Math.ceil(view.from));
    const through = at(Math.floor(view.to));
    const inspected = cursor && (linked || cursor.index === i)
      ? linkedTime(cursor.time, cursorSeries(cursor.index), cursorSeries(i)) : undefined;
    const limit = historical && !view.manual && selection ? Math.min(through, selection.to) : through;
    const spec = layout.panes[i];
    const source = history.data[plan.panes[i].ticker];
    const peer = spec.benchmark ? history.data[spec.benchmark] : undefined;
    const time = inspected ?? lastSession(source, peer, from, limit, history.dates[view.end - 1], intraday) ?? limit;
    return { from, through, time, source, end: view.end, inspecting: inspected != null };
  });
  useRegisterChartView(() => {
    const root = captureRef.current;
    if (!root || !ready || snapshot || !viewId) return null;
    const current = readings[plan.primaryPane(active)];
    const windows: LayoutWindow['windows'] = readings.map(reading =>
      reading ? [windowTime(reading.from), windowTime(reading.through)] : null);
    // Dates alone lose the blank space to the right of the most recent candle.
    const right = views.map(view => view.end ? Math.max(0, view.to - (view.end - 1)) : 0);
    const { intraday } = framed[primaryGroup];
    const wallTime = (time: number) => windowTime(intraday ? utcMsToChartSec(time * 1000, timezoneForSymbol(symbol)) : time);
    return { symbol, timeframe: primary, theme, locale, width: root.clientWidth, height: root.clientHeight,
      ...(current ? { from: wallTime(current.from), to: wallTime(current.through) } : { from: null, to: null }),
      layout: { id: viewId, linked, windows, right,
        timeframes: plan.intervals,
        manual: views.map(v => v.manual), ...(historical && selection && { selection }) } } satisfies ChartView;
  });
  useEffect(() => {
    if (ready && viewId && !snapshot && captureRef.current) return listenForCapture(viewId, captureRef.current);
  }, [captureRef, ready, viewId, snapshot]);
  const manual = views.some((v, i) => axes[i] === currentAxis && v.manual);
  const nearStart = framed.filter(axis => axes.some((a, i) => {
    if (a !== axis) return false;
    const w = manualWindows[i];
    return (views[i].manual && views[i].from <= SCROLL_LOAD_THRESHOLD)
      || (w?.timeframe === a.timeframe && a.dates && w.first < a.dates[0]);
  }));
  const failed = nearStart.filter(a => a.olderFailed);
  const selectPeriod = useCallback((period: Selection | null) => {
    reset(timeframe);
    if (anchor >= 0) setActive(anchor);
    setSelection(period);
    if (container.current) container.current.scrollTop = 0;
  }, [reset, setSelection, anchor, setActive, timeframe]);
  useLayoutEffect(() => {
    // Read at send time. Panning doesn't serialize context or rerender chat.
    contextRef.current = () => {
      const panes = plan.panes.map(({ spec, ticker, symbols }, index) => {
        const reading = readings[index];
        const { history, timeframe, intraday, timezone, status } = axes[index];
        const sources = symbols.map(symbol => {
          const { freshness, failed } = status[symbol];
          return { symbol, provider: freshness?.source, label: failed ? 'refresh failed' : freshness?.label,
            measured: freshness?.measured, lagSeconds: freshness?.lag_s, lastBarMs: freshness?.actual_latest };
        });
        if (!history || !reading) return { timeframe, sources, error: 'data unavailable' };
        const { time, from, through } = reading;
        const peer = spec.benchmark ? history.data[spec.benchmark] : undefined;
        const series = paneSeries(spec, ticker, history.data[ticker], peer, history.dates[reading.end - 1], from, intraday);
        return { ...paneContext(spec, ticker, series, from, through, time, timezone), timeframe, timezone, sources };
      });
      let period;
      if (panelBars && historical && selection) {
        const series = panelBars;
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
      return JSON.stringify({ id: identity, timeframe: primary, timezone, revision: entry?.revision,
        ...(entry?.revision === 0 && { target_id: entry.target_id, base_revision: entry.base_revision, updated_at: entry.updated_at }),
        activePane: active + 1, linked, stale, arrangement: layout.arrangement,
        sessions: layout.sessions, panels: layout.panels?.map(p => typeof p === 'string' ? p : { id: p.id, title: p.title }),
        onSelect: layout.onSelect, panes, selectedPeriod: period });
    };
    return () => { contextRef.current = null; };
  }, [contextRef, identity, entry, active, layout, axes, panelBars, readings, historical, selection, linked, stale, primary, plan, timezone]);
  const reading = readings[cursor?.index ?? active];
  const readingAxis = axes[cursor?.index ?? active];
  const latest = () => selectPeriod(null);
  const error = groups.find(g => g.error)?.error;
  const checked = ready ? Math.min(...groups.filter(g => g.history?.dates.length).map(g => g.checked)) : 0;
  const grid = layout.arrangement === 'grid' && layout.panes.length > 1;
  return (
    <>
      {!snapshot && nearStart.map(axis => <Backfill key={axis.timeframe} axis={axis} />)}
      <div className="layout-viewport" ref={captureRef}
        data-version={entry && (entry.layout === layout
          ? `${entry.id} revision ${entry.revision} updated_at ${entry.updated_at}` : 'Unsaved local edits')}
        data-selection={historical && selection ? selection.panel : undefined}
        data-unmatched-window={views.some(v => 'unmatched' in v) || undefined}>
      {showPanes ? (
        <div ref={container} className={layout.panels ? 'history-split' : 'layout-fill'}>
          <div className={grid ? 'layout-panes layout-grid' : 'layout-panes'}>
            {plan.panes.map(({ spec, ticker, symbols, locked }, index) => {
              const { history, timeframe: interval, timezone, historical, rule, status } = axes[index];
              const same = ticker === spec.benchmark;
              const control = <PaneInterval index={index} pane={spec} symbols={symbols} shared={timeframe}
                status={status} locked={locked} onChange={onPaneTimeframe} />;
              if (same || !history?.dates.length) return (
                <section key={index} onFocusCapture={() => setActive(index)} className="layout-pane text-xs" data-layout-failed={!!history}>
                  <header><strong>{ticker}</strong>{control}</header>
                  <small className="layout-no-data">{same ? spec.benchmark + ' · ' + t('marketView:layouts.sameTicker')
                    : history ? t('marketView:layouts.error', { symbol: ticker }) : t('marketView:layouts.loading')}</small>
                </section>
              );
              return <LayoutPane timeframe={interval} timezone={timezone} preferredStyle={layout.panes[index]} key={index + interval} selected={symbol} spec={spec} onStyle={onStyle}
                intervalControl={control} onActivate={setActive} active={groups.length > 1 && index === active}
                follower={!!readings[index]?.inspecting && cursor?.index !== index}
                inspecting={!!readings[index]?.inspecting}
                index={index} view={views[index]} driverRef={driverRef} onNavigate={navigate}
                focus={historical ? selection! : undefined} rule={rule}
                end={views[index].end} onLatest={historical && index === anchor ? latest : undefined} history={history} cursor={readings[index]?.time ?? null} onHover={hover} />;
            })}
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
        <div data-layout-failed={!loading} role="status" className="flex flex-1 items-center justify-center p-4 text-sm">
          {error ? t('marketView:layouts.error', { symbol: error })
            : !loading ? t('marketView:layouts.short') : t('marketView:layouts.loading')}
        </div>
      )}
      </div>
      {!snapshot && <div className="chart-bottom-bar rule-t">
        <div className="chart-range-selector">
          {groups.length > 1 && <small>{INTERVAL_LABEL[currentAxis.timeframe]}</small>}
          {(currentAxis.hasCandles || intraday) && <button type="button"
            className={!manual && !currentAxis.historical && range === null ? 'range-btn range-btn-active' : 'range-btn'}
            aria-pressed={!manual && !currentAxis.historical && range === null} onClick={() => chooseRange(null)}>
            {t('marketView:layouts.auto')}
          </button>}
          {presets.map(({ id: n, label, limited }) => <button key={n} type="button" disabled={limited}
            className={!manual && !currentAxis.historical && n === range ? 'range-btn range-btn-active' : 'range-btn'}
            aria-pressed={!manual && !currentAxis.historical && n === range} onClick={() => chooseRange(n)}>{label}</button>)}
          {manual && !currentAxis.historical && <button type="button" className="history-return tap-target" onClick={() => reset(currentAxis.timeframe)}
            title={t('marketView:chart.toolScrollLatest')}>↩ {t('marketView:historyPanels.latest')}</button>}
        </div>
        {ready && (choice?.limited ?? (!currentAxis.hasCandles && layout.sessions > available)) && <small>{t('marketView:layouts.limited', { count: available })}</small>}
        {ready && checked > 0 && <small className={stale ? 'layout-stale' : 'layout-checked'}>
          {stale ? t('marketView:layouts.stale') : t('marketView:layouts.updated', { time: mediumTime(checked, locale) })}
        </small>}
        {nearStart.some(a => a.loadingOlder) && <LoaderCircle className="animate-spin" size={13} aria-label={t('marketView:layouts.loading')} />}
        {failed.length > 0 && <button className="history-return tap-target" type="button" onClick={() => failed.forEach(a => void a.loadOlder())}>
          {t('marketView:layouts.retryOlder')}
        </button>}
        {layout.panes.length > 1 && <button type="button" className="layout-sync tap-target" aria-pressed={linked}
          onClick={toggle} title={t(groups.length > 1 ? 'marketView:layouts.mixedSyncHint' : 'marketView:layouts.syncHint')}>
          {linked ? <Link2 size={14} /> : <Unlink2 size={14} />}
          {t('marketView:layouts.sync')}
        </button>}
        <span className={readingAxis.intraday ? 'layout-date intraday' : 'layout-date'}>{reading && day(reading.time, reading.source, readingAxis.timezone).replace('T', ' ')}{readingAxis.timezone === 'UTC' && ' UTC'}</span>
      </div>}
    </>
  );
}
