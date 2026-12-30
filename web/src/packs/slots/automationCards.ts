import type { TFunction } from 'i18next';

/** One line of what a trigger is set to, as the chat's automation panel lists it. */
export interface TriggerFact {
  label: string;
  value: string;
  /** Set after the value in gray, as a qualifier. */
  tag?: string | null;
}

/** How the chat's automation cards and their panel speak of one trigger type a pack adds. */
export interface AutomationCardKind {
  /** Its name as a kind of automation, where a card prints one; none prints nothing. */
  nounKey?: string;
  /** What the panel lists for it; none lists nothing. Reads the stored config, which is untrusted. */
  facts?(config: unknown, t: TFunction, locale: string): TriggerFact[];
}

/**
 * What a pack adds to the chat's automation cards, from
 * `src/packs/<name>/slots/automationCards.ts`, by the trigger type its
 * `automationTriggers` part names. Apart from that part because only the
 * cards read it, and their words load with the chat's copy, not the
 * Automations page's.
 */
export interface AutomationCardsPart {
  kinds: Readonly<Record<string, AutomationCardKind>>;
}
