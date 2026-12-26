import React, { useEffect, useRef, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import type { ReplaySession } from './ReplaySession';
import { replayErrorText } from './replayErrors';
import type { ReplayReadout as ReplayReadoutFigures } from './replayModel';
import { formatBarTime, formatReplayMoney, formatReplayPercent, formatReplayPrice, formatReplayQty } from './replayFormat';

function tone(value: number | null | undefined): string | undefined {
  if (value == null || Math.abs(value) < 1e-9) return undefined;
  return value > 0 ? 'replay-up' : 'replay-down';
}

/**
 * The replayed account at the playhead, over the chart's top-left corner:
 * equity and its change since the start, cash, the chart symbol's position,
 * unrealized and realized P&L, dividends and interest where the account has
 * any, drawdown, and a footnote: when the figures are
 * as of, where that is not the bar itself, prices that cannot be placed on
 * the chart, the account's records the bars cannot show on time, those after
 * its end, and the feed's own notes. A figure the account does not give reads
 * as unknown. While its bars load or after they failed it shows only that,
 * never the figures of the symbol, interval or feed it was on before. Its
 * height is published as `--replay-readout-h` on the chart, so the layer
 * legend that shares the corner sits below it.
 *
 * The position's average cost reads on the chart's prices, where it can be
 * set against the candles, with the account's own figure in its tooltip where
 * a split parts the two; where it cannot be placed there, the account's own
 * figure stands. Quantities and totals are always the account's.
 */
export function ReplayReadout({ session, priceFormat }: {
  session: ReplaySession;
  /** The chart's price currency and places; the feed's currency at four places without it. */
  priceFormat?: { code: string | null; places: number };
}): React.ReactElement | null {
  const { t } = useTranslation();
  const locale = useLocale();
  const state = useSyncExternalStore(session.subscribe, session.getState);
  const ref = useRef<HTMLDivElement>(null);
  const feed = state.feed;
  const shown = state.active && state.mode === 'feed' && !!feed;

  useEffect(() => {
    const el = ref.current;
    const host = el?.parentElement;
    if (!el || !host) return;
    const ro = new ResizeObserver(() => host.style.setProperty('--replay-readout-h', `${el.offsetHeight + 8}px`));
    ro.observe(el);
    return () => {
      ro.disconnect();
      host.style.removeProperty('--replay-readout-h');
    };
  }, [shown]);

  if (!shown) return null;
  const ready = state.status === 'ready';
  const r = ready ? state.readout : null;
  const currency = feed.currency;
  const money = (v: number | null, signed = false) => formatReplayMoney(v, currency, locale, signed);
  const symbol = state.symbol;
  const position = r?.position;
  const unknown = t('marketView:replay.unknown');
  const unknownHint = t('marketView:replay.unknownHint');
  /** An amount the account gives, or that it does not. */
  const amount = (label: string, v: number | null, signed = true) => (
    <>
      <dt>{label}</dt>
      <dd className={signed ? tone(v) : undefined} title={v == null ? unknownHint : undefined}>{v == null ? unknown : money(v, signed)}</dd>
    </>
  );
  const held = (p: NonNullable<ReplayReadoutFigures['position']>) => {
    if (p.qty === 0) return <dd>{t('marketView:replay.flat')}</dd>;
    // Prices are the listing's, whatever currency the account keeps its money in.
    const code = priceFormat ? priceFormat.code : currency;
    const own = p.avgCost != null ? formatReplayPrice(p.avgCost, code, locale) : null;
    const price = p.chartCost != null
      ? formatReplayPrice(p.chartCost, code, locale, priceFormat?.places)
      : own ?? unknown;
    const rescaled = p.chartCost != null && p.chartCost !== p.avgCost;
    return (
      <dd title={own == null ? unknownHint : rescaled ? t('marketView:replay.accountPrice', { price: own }) : undefined}>
        {t('marketView:replay.positionValue', { qty: formatReplayQty(p.qty, locale), price })}
      </dd>
    );
  };
  return (
    <div ref={ref} className="replay-readout" data-html2canvas-ignore="true" aria-live="off">
      <div className="replay-readout-title" title={feed.title}>{feed.title}</div>
      {ready && state.time != null && (
        <div className="replay-readout-at">{t('marketView:replay.at', { date: formatBarTime(state.time, state.interval, locale) })}</div>
      )}
      {!ready ? (
        <div className={cn('replay-readout-empty', state.status === 'error' && 'replay-down')}>
          {state.status === 'error' ? replayErrorText(t, state) : t('marketView:replay.loading')}
        </div>
      ) : r ? (
        <dl className="replay-readout-grid">
          <dt>{t('marketView:replay.equity')}</dt>
          <dd>
            {money(r.equity)}
            {r.changePct != null && <> <span className={tone(r.change)}>{formatReplayPercent(r.changePct, locale)}</span></>}
          </dd>
          {amount(t('marketView:replay.cash'), r.cash, false)}
          {position && (
            <>
              <dt>{t('marketView:replay.position', { symbol })}</dt>
              {held(position)}
              {/* With nothing held there is no figure to be unknown. */}
              {position.qty === 0 && position.unrealized == null
                ? <><dt>{t('marketView:replay.unrealized')}</dt><dd>{money(null)}</dd></>
                : amount(t('marketView:replay.unrealized'), position.unrealized)}
            </>
          )}
          {amount(t('marketView:replay.realized'), r.realized)}
          {r.income !== undefined && amount(t('marketView:replay.income'), r.income)}
          <dt>{t('marketView:replay.drawdown')}</dt>
          <dd className={cn(r.drawdown < -0.0005 && 'replay-down')}>{formatReplayPercent(r.drawdown, locale)}</dd>
        </dl>
      ) : (
        <div className="replay-readout-empty">{t('marketView:replay.beforeStart')}</div>
      )}
      {(!!feed.notes?.length || (ready && (r?.asOf != null || r?.pricesOff || state.coverage))) && (
        <ul className="replay-readout-notes">
          {/* The feed's own times are read by its interval: a daily feed's are dates. */}
          {ready && r?.asOf != null && <li>{t('marketView:replay.asOf', { date: formatBarTime(r.asOf, feed.interval, locale) })}</li>}
          {r?.pricesOff && <li>{t('marketView:replay.pricesOff')}</li>}
          {ready && state.coverage?.late && (
            <li>
              {t('marketView:replay.coverage.late', {
                count: state.coverage.late.count,
                from: formatBarTime(state.coverage.late.from, feed.interval, locale),
                to: formatBarTime(state.coverage.late.to, feed.interval, locale),
              })}
            </li>
          )}
          {ready && state.coverage?.past && (
            <li>
              {t('marketView:replay.coverage.past', {
                count: state.coverage.past.count, date: formatBarTime(state.coverage.past.after, state.interval, locale),
              })}
            </li>
          )}
          {ready && state.coverage?.beyond && (
            <li>
              {t('marketView:replay.coverage.beyond', {
                count: state.coverage.beyond.count, date: formatBarTime(state.coverage.beyond.end, feed.interval, locale),
              })}
            </li>
          )}
          {feed.notes?.map((note, i) => <li key={i}>{note}</li>)}
        </ul>
      )}
    </div>
  );
}
