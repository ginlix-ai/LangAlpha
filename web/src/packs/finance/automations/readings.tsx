import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import type { TriggerReading } from '@/packs/slots/automations';
import type { Automation } from '@/types/automation';
import { distanceLabel } from './price';
import { PriceMeter } from './PriceMeter';
import { useWatchedReadings } from './useWatchedReadings';

/** Each price automation's distance to its trigger, its meter, and a word when its ticker has no quote. */
export function usePriceReadings(automations: readonly Automation[]): ReadonlyMap<string, TriggerReading> {
  const { t } = useTranslation();
  const locale = useLocale();
  const watched = useWatchedReadings(automations);
  return useMemo(() => {
    const out = new Map<string, TriggerReading>();
    for (const [id, w] of watched) {
      out.set(id, {
        distance: distanceLabel(w.reading, t, locale),
        settled: w.settled,
        meter: w.reading ? <PriceMeter reading={w.reading} symbol={w.symbol} /> : null,
        // A sentence, not a figure, so it takes the meter's line rather
        // than squeezing the name beside it.
        note: !w.reading && w.settled && !w.quoted ? t('automation:noQuote', { symbol: w.symbol }) : null,
      });
    }
    return out;
  }, [watched, t, locale]);
}
