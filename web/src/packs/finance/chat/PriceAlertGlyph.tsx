import { BellRing } from 'lucide-react';
import { TickerLogo } from '@/components/TickerLogo';
import type { WakeupArrival } from '@/types/chat';
import { priceAlertSymbol } from './wakeupWords';

/** A price alert's mark: the listing's logo for its bell, where there is one listing with a logo. */
export function PriceAlertGlyph({ arrival }: { arrival: WakeupArrival }) {
  const logoSymbol = priceAlertSymbol(arrival);
  return logoSymbol ? (
    <TickerLogo symbol={logoSymbol} className="[--ticker-logo-size:14px]" />
  ) : (
    <BellRing aria-hidden="true" className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-accent-primary)' }} />
  );
}
