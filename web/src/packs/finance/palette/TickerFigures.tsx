import type { ReactNode } from 'react';
import { TickerLogo } from '@/components/TickerLogo';
import { useLocale } from '@/hooks/useLocale';
import { grouped2, signedFixed2 } from '@/lib/format';
import { snapshotToStockPrice, type QuoteRow } from '@/lib/quotes';
import { cn } from '@/lib/utils';
import type { PaletteItem } from '@/components/CommandPalette/types';

/**
 * A ticker's price and day's change, as a row shows it (the change in
 * percent) or the preview does (the change and its percent), else `fallback`
 * while there is no quote.
 */
export function QuoteFigures({
  symbol,
  quote,
  className,
  full = false,
  fallback = null,
}: {
  symbol: string;
  quote: QuoteRow | undefined;
  className: string;
  full?: boolean;
  fallback?: ReactNode;
}) {
  const locale = useLocale();
  const price = quote ? snapshotToStockPrice(symbol, quote) : null;
  if (!price?.quoteAvailable) return fallback;
  const percent = `${signedFixed2(price.changePercent, locale)}%`;
  return (
    <span className={className}>
      <span>{grouped2(price.price, locale)}</span>
      <span className={cn(price.change > 0 && 'is-up', price.change < 0 && 'is-down')}>
        {full ? `${signedFixed2(price.change, locale)} (${percent})` : percent}
      </span>
    </span>
  );
}

/** A ticker row's mark: its logo, in the icon's column. */
export function TickerMark({ item, className }: { item: PaletteItem; className: string }) {
  return <TickerLogo symbol={item.of!.key} className={className} />;
}
