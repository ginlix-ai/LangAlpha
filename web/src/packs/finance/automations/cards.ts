import type { TFunction } from 'i18next';
import type { AutomationCardKind, TriggerFact } from '@/packs/slots/automationCards';
import { formatPriceTrigger, formatRetriggerMode, isPriceTriggerConfig } from './price';

/** The trigger and how it re-arms, with the market when that is not stocks. */
function priceFacts(config: unknown, t: TFunction, locale: string): TriggerFact[] {
  const trigger = isPriceTriggerConfig(config) ? config : null;
  return [
    {
      label: t('toolArtifact:trigger'),
      value: formatPriceTrigger(trigger, t, locale),
      tag: trigger?.market === 'index' ? t('automation:marketIndex') : null,
    },
    { label: t('toolArtifact:retrigger'), value: formatRetriggerMode(trigger, t) },
  ];
}

/** How the chat's cards speak of a price automation. */
export const priceCard: AutomationCardKind = {
  nounKey: 'toolArtifact:priceTrigger',
  facts: priceFacts,
};
