import { useEffect, useEffectEvent, useMemo, useRef, type ReactNode, type RefObject } from 'react';
import { Pin } from 'lucide-react';
import { usePaneDrawing } from './usePaneDrawing';
import { useCandleProfiles } from './useCandleProfiles';
import { useTranslation } from 'react-i18next';
import { ColorType, createChart, CrosshairMode, HistogramSeries, LineSeries, TickMarkType, type IChartApi, type LogicalRange, type Time, type UTCTimestamp } from 'lightweight-charts';
import { chartPriceFormat, formatPrice } from '@/lib/bars';
import { withAlpha } from '@/pages/MarketView/utils/canvasKit';
import { useTheme } from '@/contexts/ThemeContext';
import { CLOSE_LINE_COLOR, useChartTheme, MA_CONFIGS } from '@/pages/MarketView/utils/chartConstants';
import { createPricePane } from './pricePane';
import { type PriceDisplay, pricePaint } from './priceDisplay';
import { PriceStylePicker } from './PriceStylePicker';
import { canUpdateTail, day, units, isCandlePane, paneSeries, paneReading } from './paneSeries';
import type { Selection } from './HistoryPanel';
import type { SelectionRule, PriceStyle, Pane, Point } from './model.mjs';
import type { Viewport } from './useLayoutNavigation';
import type { timeline } from './useLayoutBars';

type History = ReturnType<typeof timeline>;
const labels = {
  rsi: 'marketView:layouts.rsi',
  price: 'marketView:layouts.price', breakout: 'marketView:layouts.breakout',
  strength: 'marketView:layouts.strength', correlation: 'marketView:layouts.correlation',
  volume: 'marketView:layouts.volume', index: 'marketView:layouts.index',
  drawdown: 'marketView:layouts.drawdown', volatility: 'marketView:layouts.volatility',
} as const;
export const axisWidth = 58;
const maColor = (n: number, i: number) => (MA_CONFIGS.find(c => c.period === n) ?? MA_CONFIGS[i]).color;
export function LayoutPane({ spec, preferredStyle, timeframe, timezone, selected, history, end, cursor, inspecting, follower, onHover, onLatest, focus, rule,
  index, view, driverRef, onNavigate, onStyle, intervalControl, onActivate, active }: {
  intervalControl: ReactNode; onActivate: (index: number) => void; active: boolean;
  onStyle?: (index: number, style: PriceStyle) => void;
  timeframe: string; timezone?: string; preferredStyle: PriceStyle; spec: Pane; selected: string; history: History; end: number; onLatest?: () => void;
  focus?: Selection; rule?: SelectionRule; inspecting: boolean; follower: boolean;
  index: number; view: Viewport; driverRef: RefObject<number | null>; onNavigate: (index: number, range: LogicalRange) => void;
  cursor: number | null; onHover: (index: number, time: number | null) => void;
}) {
  const { theme } = useTheme();
  const { t } = useTranslation();
  const host = useRef<HTMLDivElement>(null);
  const intraday = timeframe !== '1day';
  const { study, benchmark, period } = spec;
  const pinned = spec.symbol !== '$symbol';
  const symbol = pinned ? spec.symbol : selected;
  const source = history.data[symbol];
  const peer = benchmark ? history.data[benchmark] : undefined;
  const through = history.dates[end - 1];
  const since = study === 'index' || study === 'drawdown'
    ? history.dates[Math.min(end - 1, Math.max(0, Math.ceil(view.from)))] : history.dates[0];
  const series = useMemo(() => paneSeries(spec, symbol, source, peer, through, since, intraday),
    [spec, symbol, source, peer, through, since, intraday]);
  const { bars, rows, averages, baseline } = series;
  const dates = history.dates;
  const drawn = usePaneDrawing(spec.draw, bars, symbol, theme === 'dark', timezone);
  const drawing = drawn?.drawing;
  const candles = isCandlePane(spec);
  const { code, decimals } = history.display[symbol];
  const priceFormat = useMemo(() => chartPriceFormat({ current: { code, decimals } }), [code, decimals]);
  const colors = useChartTheme(theme);
  const ink = study === 'correlation' || study === 'rsi' ? colors.rsiLine : MA_CONFIGS[3].color;

  // Keep the chart and its canvas alive as a resize changes the visible bars.
  const navigate = useEffectEvent((range: LogicalRange) => onNavigate(index, range));
  const chartRef = useRef<IChartApi | null>(null);
  const viewApplied = useRef(false);
  const displayRef = useRef<PriceDisplay | null>(null);
  const axis = useRef<((dates: number[]) => void) | null>(null);
  const draw = useRef<((candles: typeof bars, points: typeof rows, lines: typeof averages, spec: Pane, overlay: typeof drawing, focus?: Selection, rule?: SelectionRule) => void) | null>(null);
  // Use the same identity for the chart and everything attached to it.
  const setup = useMemo(() => ({ study, candles, priceFormat, colors, ink, onHover, driverRef, index, periods: spec.ma, timezone }),
    [study, candles, priceFormat, colors, ink, onHover, driverRef, index, spec.ma, timezone]);
  useEffect(() => {
    if (!host.current) return;
    const { study, candles, priceFormat, colors, ink, onHover, driverRef, index, periods, timezone } = setup;
    const element = host.current;
    const chart = createChart(element, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: colors.bg },
        textColor: colors.text,
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      rightPriceScale: {
        borderColor: colors.grid, minimumWidth: axisWidth,
        scaleMargins: { top: 0.1, bottom: 0.1 },
      },
      localization: timezone ? { timeFormatter: (time: Time) => day(Number(time), undefined, timezone).replace('T', ' ') } : {},
      timeScale: {
        timeVisible: intraday, secondsVisible: false, borderColor: colors.grid, minBarSpacing: 0.5, lockVisibleTimeRangeOnResize: true,
        tickMarkFormatter: timezone ? (time: Time, type: TickMarkType) => {
          const label = day(Number(time), undefined, timezone);
          return type === TickMarkType.Year ? label.slice(0, 4)
            : type === TickMarkType.Month || type === TickMarkType.DayOfMonth ? label.slice(5, 10) : label.slice(11);
        } : undefined,
      },
      crosshair: { mode: CrosshairMode.Normal },
      handleScroll: { mouseWheel: true, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      handleScale: true,
    });
    chartRef.current = chart;
    // Time-only points reserve gaps without inventing a price for a holiday.
    // The first series controls axis ticks even when it is hidden.
    const calendar = chart.addSeries(LineSeries, { visible: false, ...(candles && { priceFormat }) });
    axis.current = times => calendar.setData(times.map(time => ({ time: time as UTCTimestamp })));
    const pane = candles ? createPricePane(chart, colors, { priceFormat, volumeTop: 0.82, showVolumeLabel: false }) : null;
    displayRef.current = pane?.display ?? null;
    const channel = study === 'breakout' ? (['upper', 'lower'] as const).map(key => ({
      key, series: chart.addSeries(LineSeries, { priceFormat, color: ink, lineWidth: 1, lastValueVisible: false, priceLineVisible: false }),
    })) : [];
    const volume = study === 'volume' && chart.addSeries(HistogramSeries, { color: ink });
    const line = !candles && !volume && chart.addSeries(LineSeries, { color: ink, lineWidth: 2 });
    const other = study === 'index' && chart.addSeries(LineSeries, { color: colors.rsiLine, lineWidth: 2 });
    const ma = periods?.map((n, i) => chart.addSeries(LineSeries, {
      priceFormat, color: maColor(n, i), lineWidth: 1, lastValueVisible: false, priceLineVisible: false,
    }));
    let previous: { bars: typeof bars; rows: typeof rows; style: Pane; focus?: Selection; rule?: SelectionRule; drawing: typeof drawing } | undefined;
    draw.current = (bars, rows, averages, style, drawing, focus, rule) => {
      // A drawing, a changed baseline or a historical correction may repaint
      // any point. Only a stable prefix permits a last-bar write.
      const tail = previous && (!focus || previous.bars.length === bars.length) &&
        previous.style === style && previous.focus === focus && previous.rule === rule &&
        previous.drawing === drawing && canUpdateTail(previous, bars, rows);
      previous = { bars, rows, style, focus, rule, drawing };
      const write = <T, U,>(target: { setData(data: U[]): void; update(point: U): void },
        data: T[], project: (item: T, index: number) => U) => {
        if (tail && data.length) target.update(project(data.at(-1)!, data.length - 1));
        else target.setData(data.map(project));
      };
      const pointFor = (key: 'value' | 'other' | 'upper' | 'lower') => (row: Point, i: number) => {
        const time = bars[i].time as UTCTimestamp;
        const value = row[key];
        return value != null && Number.isFinite(value) ? { time, value } : { time };
      };
      if (pane) {
        const { price, display, volume: histogram } = pane;
        const showLast = !focus || bars.at(-1)?.time === focus.to;
        const custom = style.candle && style.candle !== 'standard';
        const showVolume = style.volumeOverlays?.includes('session') ?? false;
        if (!tail) {
          price.applyOptions({ ...pricePaint(colors, style), priceLineColor: custom ? CLOSE_LINE_COLOR : '',
            lastValueVisible: showLast, priceLineVisible: showLast });
          price.priceScale().applyOptions({ scaleMargins: { top: 0.1, bottom: showVolume ? 0.2 : 0.1 } });
        }
        const opacity = (time: number) => {
          if (!focus) return 1;
          const zone = time < focus.from ? 'before' : time > focus.to ? 'after' : 'selected';
          return rule?.opacity?.[zone] ?? (zone === 'before' && (!rule || rule.before === 'auto') ? 0.4 : 1);
        };
        display.configure({ colors, style, bars: () => bars, opacity, drawing });
        write(price, bars, (bar, i) => {
          const point = { ...bar, time: bar.time as UTCTimestamp };
          if (custom) return point;
          const paint = drawing?.colors.get(i);
          if (paint) {
            const color = withAlpha(paint, opacity(bar.time));
            return { ...point, color, wickColor: color };
          }
          if (!focus) return point;
          if (!rule && bar.time < focus.from) return { ...point, color: colors.grid, wickColor: colors.text };
          const alpha = opacity(bar.time);
          if (alpha === 1) return point;
          const color = withAlpha(bar.close >= bar.open ? colors.upColor : colors.downColor, alpha);
          return { ...point, color, wickColor: color };
        });
        if (showVolume) write(histogram, bars, (bar, i) => ({
          time: bar.time as UTCTimestamp, value: bar.volume ?? 0,
          color: withAlpha(bar.close >= (bars[i - 1]?.close ?? bar.open) ? colors.upColor : colors.downColor, 0.27 * opacity(bar.time)),
        }));
        else if (!tail) histogram.setData([]);
        ma?.forEach((series, i) => write(series, averages[i], p => ({ time: p.time as UTCTimestamp, value: p.value })));
        for (const { key, series } of channel) write(series, rows, pointFor(key));
      } else if (volume) {
        const value = pointFor('value');
        write(volume, rows, (row, i) => (row.value ?? 0) >= 2 ? { ...value(row, i), color: colors.rsiLine } : value(row, i));
      } else if (line) {
        write(line, rows, pointFor('value'));
        if (other) write(other, rows, pointFor('other'));
      }
    };
    // Followers also emit range events after setVisibleLogicalRange. Only
    // the pane receiving the gesture can drive the group's viewport.
    // During a resize the range notification can precede the final pane
    // width. Measure the painted scale before reporting density to the agent.
    let pending = 0;
    const measure = () => {
      cancelAnimationFrame(pending);
      pending = requestAnimationFrame(() => {
        element.dataset.spacing = String(chart.timeScale().options().barSpacing);
      });
    };
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    chart.timeScale().subscribeVisibleLogicalRangeChange(range => {
      measure();
      if (range && viewApplied.current && driverRef.current === index) navigate(range);
    });
    chart.subscribeCrosshairMove(({ time }) => onHover(index, typeof time === 'number' ? time : null));
    return () => {
      observer.disconnect();
      cancelAnimationFrame(pending);
      viewApplied.current = false;
      chartRef.current = null;
      displayRef.current = null;
      axis.current = null;
      draw.current = null;
      chart.remove();
    };
  }, [setup, intraday]);

  useEffect(() => {
    axis.current?.(dates.slice(0, end));
  }, [dates, end, setup]);

  useEffect(() => {
    draw.current?.(bars, rows, averages, spec, drawing, focus, rule);
  }, [bars, rows, averages, spec, drawing, focus, rule, setup]);

  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const scale = chart.timeScale();
    // A replacement chart already has a default range after setData.
    // Only leave the driver alone once it has our actual viewport.
    if (viewApplied.current && view.manual && driverRef.current === index) return;
    if (!view.manual) chart.priceScale('right').applyOptions({ autoScale: true });
    scale.setVisibleLogicalRange({ from: view.from, to: view.to });
    viewApplied.current = true;
  }, [view.manual, view.from, view.to, driverRef, index, end, setup]);

  useEffect(() => {
    const plot = host.current;
    if (!plot) return;
    const x = follower && cursor != null ? chartRef.current?.timeScale().timeToCoordinate(cursor as UTCTimestamp) : null;
    if (x == null) plot.style.removeProperty('--guide');
    else plot.style.setProperty('--guide', x + 'px');
  }, [cursor, follower, view.from, view.to, bars, setup]);

  const stamp = (time: number) => day(time, source, timezone).replace('T', ' ');
  const profile = useCandleProfiles(chartRef, displayRef, bars, symbol, timeframe, spec.candle === 'volume-profile', setup, intraday ? 'UTC' : undefined);
  const activate = () => { driverRef.current = index; onActivate(index); };
  const { index: i, row } = paneReading(series, cursor);
  const format = (value: number | null | undefined) => {
    if (value == null || !Number.isFinite(value)) return '—';
    return candles ? formatPrice(value, code, decimals) : value.toFixed(2) + (units[study] ?? '');
  };
  const missing = !source.length ? symbol : peer && !peer.length ? benchmark : undefined;
  const insufficient = !bars.length || (!candles && bars.length <= (period ?? 0));
  return (
    <section data-active={active || undefined} data-timeframe={timeframe} onFocusCapture={() => onActivate(index)} className={candles ? 'layout-pane layout-candles' : 'layout-pane'}>
      <header data-drawing={spec.draw ? !drawn ? 'pending' : drawn.error ? 'error' : 'ready' : undefined}>
        {pinned && <Pin size={12} aria-label={t('marketView:layouts.pinned')} />}
        {candles && onStyle && <PriceStylePicker compact allowProfile={timeframe !== '1min'} style={preferredStyle} onChange={style => onStyle(index, style)} />}
        <strong>{symbol}</strong>
        {intervalControl}
        {drawn?.error && <span role="alert" title={drawn.error}>{drawn.error}</span>}
        <span className={profile ? 'profile-kind' : undefined}>{spec.candle && spec.candle !== 'standard'
          ? t(`marketView:priceStyle.${spec.candle === 'heikin-ashi' ? 'actual' : spec.candle}`) : t(intraday && study === 'volatility' ? 'marketView:layouts.barVolatility' : labels[study])}{period && ' · ' + period}{benchmark && ' / ' + benchmark}</span>
        {profile && <span data-profile={profile.status} title={t('marketView:priceStyle.volume-profileHint')}>{profile.label}</span>}
        {spec.ma?.map((n, j) => <span key={n} style={{ color: maColor(n, j) }}>MA{n}</span>)}
        {(study === 'index' || study === 'drawdown') && <span>{t('marketView:layouts.since', { date: baseline == null ? '—' : stamp(baseline) })}</span>}
        {onLatest && focus && (
          <button type="button" className="history-return tap-target" onClick={onLatest} title={t('marketView:historyPanels.latestHint')}>
            {stamp(focus.from)} – {stamp(focus.to)} · ↩ {t('marketView:historyPanels.latest')}
          </button>
        )}
        {!onLatest && cursor != null && <span className="pane-date">{stamp(cursor)}</span>}
        <output style={{ color: candles ? undefined : ink }}>
          {format(row?.value)}
          {study === 'index' && <span style={{ color: colors.rsiLine }}> / {format(row?.other)}</span>}
        </output>
      </header>
      {candles && inspecting && i >= 0 && <div className="relative">
        <div className="layout-ohlc">
          {stamp(bars[i].time)} · O&nbsp;{format(bars[i].open)} H&nbsp;{format(bars[i].high)} L&nbsp;{format(bars[i].low)} C&nbsp;{format(bars[i].close)}
        </div>
      </div>}
      {insufficient || missing ? <small className="layout-no-data">
        {missing ? t('marketView:layouts.error', { symbol: missing }) : t('marketView:layouts.short')}
      </small> : null}
      <div className="layout-plot" ref={host} data-overlays={spec.volumeOverlays?.join(', ')}
        data-framing={view.manual ? 'manual' : rule?.before === 'auto' ? 'adaptive' : undefined}
        onPointerDownCapture={activate} onTouchStartCapture={activate} onWheelCapture={activate} />
    </section>
  );
}
