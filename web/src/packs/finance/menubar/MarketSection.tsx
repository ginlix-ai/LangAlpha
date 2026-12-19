import { useTranslation } from 'react-i18next';
import { Sparkline } from '@/components/charts/Sparkline';
import { TickerLabel } from '@/components/TickerLogo';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { openInMain } from '@/lib/desktop';
import { DASH, grouped2 } from '@/lib/format';
import { indexName } from '@/lib/indices';
import { marketPhase, marketPhaseKey, type MarketPhase } from '@/lib/marketUtils';
import { moveTone } from '@/lib/priceMove';
import { utcMsToETTime } from '@/lib/utils';
import { minutesLeftInPhase } from './glanceSummary';
import { Pending } from '@/pages/DesktopMenubar/primitives';
import type { SectionProps } from '@/pages/DesktopMenubar/panelContext';
import { marketPath, usePanelMarketStatus } from './panelMarket';
import { ExtendedLine, Move } from './quoteRows';
import { useQuoteTiles, type QuoteTile } from '@/lib/quotes/useQuoteTiles';

function useDuration() {
  const { t } = useTranslation();
  return (minutes: number) => {
    const h = Math.floor(minutes / 60);
    const m = minutes % 60;
    return h > 0 ? t('settings:menubar.duration.hoursMinutes', { h, m }) : t('settings:menubar.duration.minutes', { m });
  };
}

function MarketStatusLine({ phase, active }: { phase: MarketPhase; active: boolean }) {
  const { t } = useTranslation();
  const duration = useDuration();
  const now = useNow(60_000, active);
  const left = minutesLeftInPhase(phase, utcMsToETTime(now));
  const countdown =
    left == null
      ? null
      : phase === 'open'
        ? t('settings:menubar.market.closesIn', { time: duration(left) })
        : phase === 'pre'
          ? t('settings:menubar.market.opensIn', { time: duration(left) })
          : t('settings:menubar.market.endsIn', { time: duration(left) });
  return (
    <div className="mb-status">
      <span className="mb-status-dot" data-phase={phase} aria-hidden="true" />
      <span className="mb-status-label">{t(marketPhaseKey(phase))}</span>
      {countdown && <span className="mb-status-left">{countdown}</span>}
    </div>
  );
}

function Tile({ tile }: { tile: QuoteTile }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const symbol = tile.ref.symbol.toUpperCase();
  const isIndex = tile.ref.kind === 'index';
  const tone = moveTone(tile.quoteAvailable ? tile.pct : null);
  const name = (isIndex && indexName(symbol, 'long', t)) || symbol;
  return (
    <button
      type="button"
      className="mb-tile"
      onClick={() => openInMain(marketPath(isIndex ? `^${symbol}` : symbol))}
      title={name}
      aria-busy={tile.pending || undefined}
    >
      <span className="mb-tile-name">
        <TickerLabel symbol={isIndex ? null : symbol}>{name}</TickerLabel>
      </span>
      {tile.pending ? (
        <Pending className="mb-tile-price" />
      ) : (
        <span className="mb-tile-price mb-num">{tile.price != null ? grouped2(tile.price, locale) : DASH}</span>
      )}
      <Move value={tile.pct} pending={tile.pending} className="mb-tile-move" />
      {tile.ext && <ExtendedLine ext={tile.ext} className="mb-tile-ext" />}
      <span className="mb-tile-spark">
        {tile.line.length > 1 && <Sparkline values={tile.line} color={tone} height={16} fill={false} strokeWidth={1.25} />}
      </span>
    </button>
  );
}

export function MarketSection({ active, settings }: SectionProps) {
  const { t } = useTranslation();
  const marketStatus = usePanelMarketStatus();
  const tiles = useQuoteTiles(settings.panel.tiles, active, marketStatus, { lines: true });
  return (
    <section className="mb-section mb-market" aria-label={t('settings:menubar.market.title')}>
      <MarketStatusLine phase={marketPhase(marketStatus)} active={active} />
      {tiles.length > 0 && (
        <div className="mb-tiles">
          {tiles.map((tile) => (
            <Tile key={`${tile.ref.kind}:${tile.ref.symbol}`} tile={tile} />
          ))}
        </div>
      )}
    </section>
  );
}
