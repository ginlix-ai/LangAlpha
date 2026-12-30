import type { TFunction } from 'i18next';
import type { Anchor } from '../types';

/**
 * One trigger type a pack adds, by the name the server stores, as everything
 * that lists automations speaks of it. Its words read the stored config,
 * which is untrusted: a config that is not one of its own reads as the
 * kind's own fallback words.
 */
export interface TriggerKindEntry {
  /** Among the trigger picker's choices: next to `cron`, `once` or an earlier pack's. */
  place: Anchor;
  /** Its name in the picker. */
  labelKey: string;
  /**
   * It waits on something other than the clock, so an automation of it is
   * listed as watching rather than scheduled, and never as next due.
   */
  listens?: boolean;
  /** The compact line under an automation's name. */
  line(config: unknown, t: TFunction, locale: string): string;
  /** The inspector's sentence for it. */
  sentence(config: unknown, t: TFunction, locale: string): string;
}

/**
 * The trigger types a pack adds, from
 * `src/packs/<name>/slots/automationTriggers.ts`, as every list of
 * automations words them: the Automations page, its dashboard widget and the
 * chat's cards. UI-free and small, since all of those read it; how the form
 * reads and writes a type is in `automationForms`, and what draws one in
 * `automations`.
 */
export interface AutomationTriggersPart {
  kinds: Readonly<Record<string, TriggerKindEntry>>;
}
