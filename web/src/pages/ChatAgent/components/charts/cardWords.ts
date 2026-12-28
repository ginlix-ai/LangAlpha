/**
 * What the cards and their panels call things and how they print a figure,
 * from what `cardReaders` read: an automation's trigger and schedule. One
 * place, so a card and the panel it opens say the same words.
 */
import type { TFunction } from 'i18next';
import { relativeTime } from '@/lib/format';
import { cronToHuman } from '@/pages/Automations/utils/cron';
import { triggerKind } from '@/pages/Automations/utils/triggerKinds';
import { cardKind } from './automationCardKinds';
import type { Automation } from './cardReaders';

// ─── Automations: the card and its panel ────────────────────────────

const TRIGGER_KIND_KEYS: Record<string, string> = {
  cron: 'toolArtifact:recurring',
  once: 'toolArtifact:oneTime',
};

/** The kind of trigger in a word, or undefined for one the catalog has no word for. */
export function triggerNoun(automation: Automation, t: TFunction): string | undefined {
  const type = automation.triggerType;
  const key = type && (TRIGGER_KIND_KEYS[type] ?? cardKind(type)?.nounKey);
  return key ? t(key) : undefined;
}

/** When it runs, in words: what a pack's trigger waits for, the schedule, or the next run. */
export function scheduleLabel(automation: Automation, t: TFunction, locale: string, now: number): string {
  const kind = automation.triggerType ? triggerKind(automation.triggerType) : undefined;
  if (kind) return kind.line(automation.triggerConfig, t, locale);
  if (automation.triggerType === 'cron' && automation.schedule) return cronToHuman(automation.schedule, t, locale);
  if (automation.nextRunAt) return relativeTime(automation.nextRunAt, locale, now);
  return automation.schedule ?? '';
}
