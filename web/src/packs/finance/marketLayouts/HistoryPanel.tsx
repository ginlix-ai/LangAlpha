import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useTheme } from '@/contexts/ThemeContext';
import { useLocale } from '@/hooks/useLocale';
import { formatMoney } from '@/lib/bars';
import { createDateFormatter } from '@/lib/format';
import { readTheme } from '@/lib/appBridge/hostContext';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import { PANEL_RENDER_MS } from './panelTiming';
import { day } from './paneSeries';
import type { Panel, Selection } from './model.mjs';
import custom from './panels/custom.html?raw';
import base from './panels/base.html?raw';
import similar from './panels/similar.html?raw';
import monthly from './panels/monthly.html?raw';
import events from './panels/events.html?raw';
import type { EventRows, SelectedPeriod } from './panelHistory';

const shortMonth = createDateFormatter({ month: 'short', timeZone: 'UTC' });
const templates = { 'similar-periods': similar, 'monthly-returns': monthly, 'big-moves': events, drawdowns: events, squeezes: events, 'opening-range': events };
const titles = { 'similar-periods': 'similar', 'monthly-returns': 'monthly', 'big-moves': 'events.moves', drawdowns: 'events.drawdowns', squeezes: 'events.squeezes', 'opening-range': 'events.opening' };

interface Props {
  timezone?: string;
  panel: Panel;
  studyEvents?: EventRows;
  priceDecimals?: number;
  symbol: string;
  bars: ChartBar[];
  selection: Pick<SelectedPeriod, 'start' | 'end'> | null;
  onSelect: (period: Selection) => void;
}

// This frame receives only the bars for the displayed ticker. It has no
// network or storage grant and may only select dates in its own series.
export function HistoryPanel({ timezone, panel, studyEvents, priceDecimals, symbol, bars: current, selection, onSelect }: Props) {
  const { t } = useTranslation();
  const { theme } = useTheme();
  const [initialPalette] = useState(() => readTheme(theme));
  const locale = useLocale();
  const frame = useRef<HTMLIFrameElement>(null);
  // Keep the active hit and its filter inside the sandbox. Read tokens
  // after ThemeProvider stamps the root, and resend on document load.
  const updateTheme = useCallback(() => {
    frame.current?.contentWindow?.postMessage({ type: 'market:theme', theme: readTheme(theme) }, '*');
  }, [theme]);
  useEffect(updateTheme, [updateTheme]);
  // Keep event controls and custom filters mounted as bars arrive. Version
  // the table so a queued click cannot address a different session.
  const [initialBars] = useState(current);
  const eventRows = useMemo(() => {
    if (panel !== 'opening-range') return studyEvents;
    const price = (value: number) => formatMoney(value, null, locale, { decimals: priceDecimals, grouping: false });
    return studyEvents?.map(row => 'high' in row
      ? { ...row, highLabel: price(row.high), lowLabel: price(row.low) } : row);
  }, [panel, studyEvents, priceDecimals, locale]);
  const [rowsAtLoad] = useState(eventRows);
  const [{ bars, version }, setHistory] = useState({ bars: current, version: 0 });
  const head = current.at(-1)!;
  if (bars.length !== current.length || bars.at(-1)?.time !== head.time || bars.at(-1)?.tradeDay !== head.tradeDay ||
      bars.some((bar, i) => i < bars.length - 1 && bar !== current[i])) setHistory({ bars: current, version: version + 1 });
  const customPanel = typeof panel === 'object';
  const eventPanel = !customPanel && templates[panel] === events;
  const frameBars = customPanel || eventPanel ? initialBars : bars;
  const panelBar = useCallback(({ time, tradeDay, open, high, low, close, volume }: ChartBar) =>
    ({ date: day(tradeDay ?? time, undefined, timezone), open, high, low, close, volume }), [timezone]);
  const updateHistory = useCallback(() => {
    if (!version || (!customPanel && !eventPanel)) return;
    const message = { type: 'market:history', version };
    if (customPanel) {
      frame.current?.contentWindow?.postMessage({ ...message, bars: bars.map(panelBar) }, '*');
      return;
    }
    const dates = bars.map(bar => day(bar.tradeDay ?? bar.time, undefined, timezone));
    const legend = panel === 'drawdowns' ? t('marketView:historyPanels.events.since', { date: dates[0].slice(0, 10) })
      : t(`marketView:historyPanels.${timezone ? 'intraday' : 'events'}.recentSessions`, { count: Math.min(252, bars.length - 1) });
    frame.current?.contentWindow?.postMessage({ ...message, dates, legend }, '*');
  }, [customPanel, eventPanel, bars, version, panelBar, panel, t, timezone]);
  useLayoutEffect(updateHistory, [updateHistory]);
  const id = typeof panel === 'string' ? panel : panel.id;
  const updateHead = useCallback(() => {
    if (!frame.current) return;
    const bar = panelBar(head);
    frame.current.dataset.head = JSON.stringify(bar);
    frame.current.contentWindow?.postMessage({ type: 'market:head', bar, events: eventRows }, '*');
  }, [head, panelBar, eventRows]);
  useLayoutEffect(updateHead, [updateHead]);
  const title = typeof panel === 'object' ? panel.title : timezone && panel === 'big-moves'
    ? t('marketView:historyPanels.intraday.moves') : t(`marketView:historyPanels.${titles[panel]}`);
  const customCopy = useMemo(() => ({
    locale,
    labels: {
      panelTimeout: t('marketView:historyPanels.panelTimeout'),
      panelFailed: t('marketView:historyPanels.panelFailed'),
      panelResult: t('marketView:historyPanels.panelResult'),
      hitGeometry: t('marketView:historyPanels.hitGeometry'),
      hitDates: t('marketView:historyPanels.hitDates'),
      dataChanged: t('marketView:historyPanels.dataChanged'),
    },
  }), [locale, t]);
  const [initialCopy] = useState(customCopy);
  const updateLocale = useCallback(() => {
    if (customPanel) frame.current?.contentWindow?.postMessage({ type: 'market:locale', ...customCopy }, '*');
  }, [customPanel, customCopy]);
  useLayoutEffect(updateLocale, [updateLocale]);

  const srcDoc = useMemo(() => {
    const rows = frameBars.map(bar => [panelBar(bar).date, bar.close] as const);
    const count = Math.min(252, rows.length - 1);
    const eventLabels = (group: 'events' | 'intraday') => t(`marketView:historyPanels.${group}`, {
      returnObjects: true, count, date: rows[0][0].slice(0, 10),
    });
    const context = {
      rows, theme: initialPalette,
      ...(typeof panel === 'object' ? {
        program: panel.render, symbol, renderMs: PANEL_RENDER_MS, bars: frameBars.map(panelBar),
        locale: initialCopy.locale, labels: { title, ...initialCopy.labels },
      } : templates[panel] === events ? {
        locale, panel, events: rowsAtLoad,
        labels: {
          title, short: t('marketView:historyPanels.short'),
          ...eventLabels('events'),
          ...(timezone && panel !== 'opening-range' && eventLabels('intraday')),
        },
      } : {
        locale,
        labels: {
          title,
          months: panel === 'monthly-returns' ? Array.from({ length: 12 }, (_, i) =>
            shortMonth(Date.UTC(2020, i, 1), locale).replace('月', '')) : undefined,
          short: t('marketView:historyPanels.short'),
          recent: t('marketView:historyPanels.recent'),
          match: t('marketView:historyPanels.match'),
          next: t('marketView:historyPanels.next'),
          medians: t('marketView:historyPanels.medians'),
          all: t('marketView:historyPanels.all'),
          method: t('marketView:historyPanels.method'),
          choose: t('marketView:historyPanels.choose'),
          through: t('marketView:historyPanels.through', { date: rows.at(-1)?.[0] }),
          monthlyHint: t('marketView:historyPanels.monthlyHint'),
        },
      }),
    };
    return base.replace('<!--PANEL-->', () => typeof panel === 'string' ? templates[panel] : custom)
      .replace('/*CONTEXT*/', () => JSON.stringify(context).replaceAll('<', '\\u003c'));
  }, [panel, symbol, frameBars, panelBar, locale, initialPalette, initialCopy, rowsAtLoad, title, t, timezone]);

  const lookback = useRef<number | null>(null);
  const selectedInFrame = useRef(false);
  const selected = !!selection;
  const { start = -1, end = -1 } = selection ?? {};
  const restoreSelection = useCallback(() => {
    const valid = start >= 0 && end >= start;
    frame.current?.contentWindow?.postMessage(valid
      ? { type: 'market:restore', start, end } : { type: 'market:reset' }, '*');
    return valid;
  }, [start, end]);

  useLayoutEffect(() => {
    function receive(event: MessageEvent) {
      if (!frame.current || event.source !== frame.current.contentWindow || event.origin !== 'null') return;
      const { type, start, end } = event.data ?? {};
      if (id === 'similar-periods' && type === 'market:lookback' && [10, 20, 40].includes(event.data.length)) {
        lookback.current = event.data.length;
        return;
      }
      if (type !== 'market:select' || !Number.isInteger(start) || !Number.isInteger(end)) return;
      const valid = start >= 0 && end >= start && end < bars.length &&
        (id === 'drawdowns' || id === 'squeezes' || id === 'opening-range' || end - start < 126);
      // Filter values stay inside the sandbox. Only commit one if the dates
      // still refer to the same bar table when the click reaches the host.
      // A close-only update leaves the history version unchanged. A combined
      // action also depends on the quote its filter successfully rendered.
      const accepted = valid && (!(eventPanel || customPanel) || event.data.version === version) &&
        (!customPanel || event.data.head === undefined || event.data.head === frame.current.dataset.head);
      if (customPanel) frame.current.contentWindow?.postMessage({ type: 'market:selection', accepted }, '*');
      if (!accepted) {
        if (eventPanel) restoreSelection();
        return;
      }
      const period: Selection = { from: bars[start].time, to: bars[end].time, panel: id };
      if (id === 'similar-periods') {
        const length = end - start - 10;
        if (![10, 20, 40].includes(length)) return;
        period.match = { time: bars[end - 10].time, length };
      }
      selectedInFrame.current = true;
      onSelect(period);
    }
    window.addEventListener('message', receive);
    return () => window.removeEventListener('message', receive);
  }, [bars, id, onSelect, customPanel, eventPanel, version, restoreSelection]);

  useLayoutEffect(() => {
    // Event ranges can grow while selected. Other panels own their click
    // state. Echoing a Similar periods click would re-rank the choices.
    if (eventPanel || selectedInFrame.current !== selected) selectedInFrame.current = restoreSelection();
  }, [eventPanel, selected, restoreSelection, version]);

  // A remount or fresh bars replace the frame. Restore the highlight without
  // replaying the user's click, which would reset the chart's manual zoom.
  function restore() {
    updateTheme();
    updateLocale();
    updateHistory();
    updateHead();
    if (!selection && lookback.current) {
      frame.current?.contentWindow?.postMessage({ type: 'market:lookback', length: lookback.current }, '*');
    }
    selectedInFrame.current = restoreSelection();
  }

  return <iframe key={srcDoc} data-panel={id} data-version={version} ref={frame} onLoad={restore} className="market-panel-frame" title={title} sandbox="allow-scripts" srcDoc={srcDoc} />;
}
