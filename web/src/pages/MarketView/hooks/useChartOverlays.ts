import { useEffect, useMemo, useRef, type RefObject } from 'react';
import { createSeriesMarkers } from 'lightweight-charts';
import type { ISeriesApi, ISeriesMarkersPluginApi, SeriesMarker, SeriesMarkerBar, Time } from 'lightweight-charts';
import { onUSTradeCalendar, timezoneForSymbol, venueTradeDateOfChartSec, type ChartBar } from '@/lib/bars';
import { chartSecToDateStr, dateStrInTz } from '@/lib/utils';
import { getChartTheme } from '../utils/chartConstants';

interface EarningsEntry {
  date?: string | null;
  fiscalDateEnding?: string;
  epsActual?: number | null;
  epsEstimate?: number | null;
  [key: string]: unknown;
}

interface GradeEntry {
  date?: string;
  action?: string;
  [key: string]: unknown;
}

interface OverlayData {
  grades?: GradeEntry[];
  [key: string]: unknown;
}

interface OverlayVisibility {
  earnings?: boolean;
  grades?: boolean;
  [key: string]: boolean | undefined;
}

type OverlayBar = Pick<ChartBar, 'time' | 'tradeDay'>;
type OverlayMarker = SeriesMarker<Time>;

const DAY_SECONDS = 86400;
const NO_MARKERS: OverlayMarker[] = [];

const VALID_MARKER_SHAPES: ReadonlySet<string> = new Set([
  'arrowUp',
  'arrowDown',
  'circle',
  'square',
]);

/** Every field a marker is drawn from, so two lists equal on these draw the same. */
const MARKER_FIELDS = ['time', 'position', 'shape', 'color', 'text', 'id', 'size', 'price'] as const;

function sameMarkers(a: readonly OverlayMarker[], b: readonly OverlayMarker[]): boolean {
  if (a === b) return true;
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    for (const f of MARKER_FIELDS) if (a[i][f] !== b[i][f]) return false;
  }
  return true;
}

/**
 * An earnings report or an analyst grade, ready to place. Each carries a
 * result, so a replay shows it only once the reader at the playhead could
 * have known it.
 */
interface OverlayEvent {
  marker: Omit<SeriesMarkerBar<Time>, 'time'>;
  /** Live: chart seconds, the marker sitting on the first bar opening at or after this. */
  at: number;
  /**
   * Replay: the date the record came out, `YYYY-MM-DD` on the venue's
   * calendar, or null when it names none (an earnings row dated only by its
   * fiscal period end, which says nothing of when it was reported).
   */
  day: string | null;
}

const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})$/;

/**
 * A record's date, `YYYY-MM-DD`, in `tz`: the date part as written, or for
 * an instant with a zone, its date in `tz`. Any time of day is dropped.
 */
function recordDay(dateStr: string, tz: string): string | null {
  if (INSTANT.test(dateStr)) {
    const ms = Date.parse(dateStr);
    return Number.isFinite(ms) ? dateStrInTz(ms, tz) : null;
  }
  const day = /^\d{4}-\d{2}-\d{2}/.exec(dateStr)?.[0];
  return day && Number.isFinite(Date.parse(`${day}T00:00:00Z`)) ? day : null;
}

/** Midnight of a `YYYY-MM-DD` date in chart seconds (venue wall clock written as UTC). */
const dayStart = (day: string): number => Date.parse(`${day}T00:00:00Z`) / 1000;

/**
 * The first bar at or after `at`, or null for no marker: before the first
 * bar's day (the loaded range does not reach it) or past the last bar. Bar
 * times are the venue's wall clock written as UTC seconds, the encoding
 * `YYYY-MM-DD` parses to, so a weekend date lands on the next session's first bar.
 */
function snapToBar(bars: readonly OverlayBar[], at: number): number | null {
  const n = bars.length;
  if (n === 0 || !Number.isFinite(at) || at < Math.floor(bars[0].time / DAY_SECONDS) * DAY_SECONDS) return null;
  let lo = 0;
  let hi = n;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (bars[mid].time < at) lo = mid + 1;
    else hi = mid;
  }
  return lo < n ? bars[lo].time : null;
}

/**
 * Manages series markers on the candlestick series.
 * Combines earnings surprises, analyst grade changes, and caller-supplied
 * agent markers into one markers plugin (``setMarkers`` replaces the full
 * list each call, so all sources must merge here). The plugin is created
 * once per series and reused, since each ``createSeriesMarkers`` call would
 * attach another primitive to the series.
 *
 * Live, an earnings or grade marker sits on the first bar at or after its
 * date as `Date` parses it (a bare date at that day's midnight).
 *
 * `replaying`: the last bar of `chartData` is a replay's playhead. An earnings
 * report or grade shows only when its date, read on the venue's calendar with
 * any time of day ignored, is strictly before the playhead bar's session date,
 * and sits on the first bar of that date. A report dated only by its fiscal
 * period never shows. The agent's markers come already cut at the playhead.
 *
 * The list is compared by content with the one last set and set again only
 * when it differs, so a new bar, or a caller's equal markers in a new array,
 * redraws nothing.
 */
export function useChartOverlays(
  candlestickSeriesRef: RefObject<ISeriesApi<'Candlestick'> | null>,
  chartData: readonly OverlayBar[] | null,
  earningsData: EarningsEntry[] | null,
  overlayData: OverlayData | null,
  overlayVisibility: OverlayVisibility | null,
  symbol: string | null,
  extraMarkers: OverlayMarker[] = NO_MARKERS,
  theme: 'dark' | 'light' = 'dark',
  { chartTz, replaying = false }: { chartTz?: string; replaying?: boolean } = {},
): void {
  const pluginRef = useRef<{ series: ISeriesApi<'Candlestick'>; plugin: ISeriesMarkersPluginApi<Time> } | null>(null);
  const shownRef = useRef<{ series: ISeriesApi<'Candlestick'>; markers: OverlayMarker[] } | null>(null);
  // The venue's clock: the one the playhead's session date is read on, so a record's date is too.
  const tz = chartTz ?? timezoneForSymbol(symbol);
  const usTradeDate = onUSTradeCalendar(symbol);

  const events = useMemo(() => {
    const out: OverlayEvent[] = [];
    // Themed profit/loss pair — canvas markers can't read CSS variables, so
    // they go through the resolved chart theme, never hex literals.
    const { upColor, downColor, text: neutralColor } = getChartTheme(theme);
    const add = (dateStr: string, published: boolean, marker: OverlayEvent['marker']) => {
      out.push({
        marker,
        at: Math.floor(new Date(dateStr).getTime() / 1000),
        day: published ? recordDay(dateStr, tz) : null,
      });
    };

    if (overlayVisibility?.earnings && Array.isArray(earningsData)) {
      for (const e of earningsData) {
        const date = e.date || e.fiscalDateEnding;
        if (!date) continue;
        const published = !!e.date;
        if (e.epsActual == null || e.epsEstimate == null) {
          add(date, published, { position: 'aboveBar', shape: 'circle', color: neutralColor, text: 'E' });
          continue;
        }
        const isBeat = e.epsActual >= e.epsEstimate;
        add(date, published, {
          position: isBeat ? 'belowBar' : 'aboveBar',
          shape: isBeat ? 'arrowUp' : 'arrowDown',
          color: isBeat ? upColor : downColor,
          text: 'E',
        });
      }
    }

    if (overlayVisibility?.grades && Array.isArray(overlayData?.grades)) {
      for (const g of overlayData.grades) {
        if (!g.date) continue;
        const isUpgrade = g.action === 'upgrade' || g.action === 'Upgrade';
        add(g.date, true, {
          position: isUpgrade ? 'belowBar' : 'aboveBar',
          shape: isUpgrade ? 'arrowUp' : 'arrowDown',
          color: isUpgrade ? upColor : downColor,
          text: isUpgrade ? '↑' : '↓',
        });
      }
    }
    return out;
  }, [earningsData, overlayData, overlayVisibility, theme, tz]);

  useEffect(() => {
    const series = candlestickSeriesRef.current;
    const setMarkers = (markers: OverlayMarker[]): void => {
      if (!series) return;
      try {
        if (pluginRef.current?.series !== series) {
          pluginRef.current = { series, plugin: createSeriesMarkers(series) };
        }
        pluginRef.current.plugin.setMarkers(markers);
      } catch (_) {
        /* series may be disposed */
      }
    };
    if (!series || !chartData || chartData.length === 0) {
      if (shownRef.current) setMarkers([]);
      shownRef.current = null;
      return;
    }

    const markers: OverlayMarker[] = [];
    if (replaying) {
      const head = chartData[chartData.length - 1];
      const session = head.tradeDay != null ? chartSecToDateStr(head.tradeDay) : venueTradeDateOfChartSec(head.time, tz, usTradeDate);
      for (const e of events) {
        if (e.day == null || !(e.day < session)) continue;
        const time = snapToBar(chartData, dayStart(e.day));
        if (time != null) markers.push({ ...e.marker, time: time as Time });
      }
    } else {
      for (const e of events) {
        const time = snapToBar(chartData, e.at);
        if (time != null) markers.push({ ...e.marker, time: time as Time });
      }
    }
    markers.push(...extraMarkers);

    // Drop any marker without a valid shape/time. setMarkers replaces the whole
    // list and throws on a malformed entry, so one bad agent marker would
    // otherwise blank every marker here — earnings and grades included.
    const safeMarkers = markers.filter(
      (m) => VALID_MARKER_SHAPES.has(m.shape) && Number.isFinite(m.time as number),
    );

    // Sort markers by time (required by lightweight-charts)
    safeMarkers.sort((a, b) => (a.time as number) - (b.time as number));

    const shown = shownRef.current;
    if (shown && shown.series === series && sameMarkers(shown.markers, safeMarkers)) return;
    shownRef.current = { series, markers: safeMarkers };
    setMarkers(safeMarkers);
  }, [candlestickSeriesRef, chartData, events, replaying, extraMarkers, tz, usTradeDate]);

  // The markers go with the chart.
  useEffect(() => () => {
    try { pluginRef.current?.plugin.setMarkers([]); } catch (_) { /* series may be disposed */ }
    shownRef.current = null;
  }, []);
}
