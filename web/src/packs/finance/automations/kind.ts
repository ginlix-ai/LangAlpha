import type { TriggerKindEntry } from '@/packs/slots/automationTriggers';
import { formatPriceTrigger, formatRetriggerMode } from './price';
import type { PriceTriggerConfig } from './types';

/** A stored config as the formatters take it; each checks what it reads. */
const asPrice = (config: unknown) => config as PriceTriggerConfig | null | undefined;

/** The server's `price` trigger: a run when a ticker crosses a level or moves by a share. */
export const priceKind: TriggerKindEntry = {
  place: 'end',
  labelKey: 'automation:triggerPrice',
  listens: true,
  line: (config, t) => formatPriceTrigger(asPrice(config), t),
  sentence: (config, t) =>
    t('automation:sentenceWatching', {
      condition: formatPriceTrigger(asPrice(config), t),
      retrigger: formatRetriggerMode(asPrice(config), t),
    }),
};
