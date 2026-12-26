import React, { useEffect, useId, useRef, useState, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown } from 'lucide-react';
import { Disclosure } from '@/components/ui/Disclosure';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import type { ReplaySession } from './ReplaySession';
import { replayErrorText } from './replayErrors';
import { releaseClicked } from './replayKeys';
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
 *
 * On a `narrow` chart it would hide the candles, so it is one line, the equity
 * and its change, dated where they are from before the bar, or that the account
 * has no record yet, and a tap opens the rest, the notes too.
 */
export function ReplayReadout({ session, narrow = false, priceFormat }: {
  session: ReplaySession;
  narrow?: boolean;
  /** The chart's price currency and places; the feed's currency at four places without it. */
  priceFormat?: { code: string | null; places: number };
}): React.ReactElement | null {
  const { t } = useTranslation();
  const locale = useLocale();
  const state = useSyncExternalStore(session.subscribe, session.getState);
  const ref = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const bodyId = useId();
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
  const equity = r && (
    <>
      {money(r.equity)}
      {r.changePct != null && <> <span className={tone(r.change)}>{formatReplayPercent(r.changePct, locale)}</span></>}
    </>
  );
  const asOfDate = r?.asOf != null ? formatBarTime(r.asOf, feed.interval, locale) : null;
  /** The feed's own times are read by its interval: a daily feed's are dates. */
  const asOf = asOfDate && { date: asOfDate, said: t('marketView:replay.asOf', { date: asOfDate }) };
  const coverage = ready ? state.coverage : null;
  const notes = [
    asOf && asOf.said,
    r?.pricesOff && t('marketView:replay.pricesOff'),
    coverage?.late && t('marketView:replay.coverage.late', {
      count: coverage.late.count,
      from: formatBarTime(coverage.late.from, feed.interval, locale),
      to: formatBarTime(coverage.late.to, feed.interval, locale),
    }),
    coverage?.past && t('marketView:replay.coverage.past', {
      count: coverage.past.count, date: formatBarTime(coverage.past.after, state.interval, locale),
    }),
    coverage?.beyond && t('marketView:replay.coverage.beyond', {
      count: coverage.beyond.count, date: formatBarTime(coverage.beyond.end, feed.interval, locale),
    }),
    ...(feed.notes ?? []),
  ].filter((note): note is string => !!note);
  // What it is waiting for or could not load is always said, and alone.
  const folds = narrow && ready && (r != null || notes.length > 0);
  const title = <span className="replay-readout-title" title={feed.title}>{feed.title}</span>;
  const body = (
    <>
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
          <dd>{equity}</dd>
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
      {(folds || !narrow) && notes.length > 0 && (
        <ul className="replay-readout-notes">{notes.map((note, i) => <li key={i}>{note}</li>)}</ul>
      )}
    </>
  );
  return (
    <div ref={ref} className={cn('replay-readout', narrow && 'replay-readout-narrow clips-focus-ring', folds && open && 'replay-readout-open')} data-html2canvas-ignore="true" aria-live="off">
      {folds ? (
        <>
          <button type="button" className="replay-readout-toggle" aria-expanded={open} aria-controls={bodyId} onClick={(e) => { releaseClicked(e); setOpen(!open); }}>
            {open ? title : r ? (
              <>
                <span className="sr-only">{t('marketView:replay.equity')}</span>
                <span className="replay-readout-equity">{equity}</span>
                {asOf && <><span className="sr-only">{asOf.said}</span><span className="replay-readout-at" aria-hidden="true">{asOf.date}</span></>}
              </>
            ) : <span className="replay-readout-empty">{t('marketView:replay.beforeStart')}</span>}
            <ChevronDown size={14} aria-hidden="true" />
          </button>
          <Disclosure open={open} id={bodyId}>{body}</Disclosure>
        </>
      ) : <>{title}{body}</>}
    </div>
  );
}
