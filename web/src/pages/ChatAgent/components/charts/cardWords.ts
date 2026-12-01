/**
 * What the cards and their panels call things and how they print a figure,
 * from what `cardReaders` read: an automation's trigger and schedule. One
 * place, so a card and the panel it opens say the same words.
 */
import type { TFunction } from 'i18next';
import { relativeTime } from '@/lib/format';
import { cronToHuman } from '@/pages/Automations/utils/cron';
import { formatPriceTrigger } from '@/pages/Automations/utils/price';
import type { Automation } from './cardReaders';

// ─── Automations: the card and its panel ────────────────────────────

const TRIGGER_KIND_KEYS: Record<string, string> = {
  cron: 'toolArtifact:recurring',
  once: 'toolArtifact:oneTime',
  price: 'toolArtifact:priceTrigger',
};

/** The kind of trigger in a word, or undefined for one the catalog has no word for. */
export function triggerKind(automation: Automation, t: TFunction): string | undefined {
  const key = automation.triggerType && TRIGGER_KIND_KEYS[automation.triggerType];
  return key ? t(key) : undefined;
}

/** When it runs, in words: the price it waits for, the schedule, or the next run. */
export function scheduleLabel(automation: Automation, t: TFunction, locale: string, now: number): string {
  if (automation.triggerType === 'price') return formatPriceTrigger(automation.priceTrigger, t);
  if (automation.triggerType === 'cron' && automation.schedule) return cronToHuman(automation.schedule, t, locale);
  if (automation.nextRunAt) return relativeTime(automation.nextRunAt, locale, now);
  return automation.schedule ?? '';
}
