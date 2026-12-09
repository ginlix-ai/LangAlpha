import type { LucideIcon } from 'lucide-react';
import type { ComposerScope } from '@/components/ui/chat-input.types';
import type { FormProblem, FormState } from '@/pages/Automations/utils/form';
import type { Automation, AutomationUpdatePayload } from '@/types/automation';
import type { Anchor } from '../types';

/** The part of a request body that says what starts the automation. */
export type TriggerBody = Pick<AutomationUpdatePayload, 'cron_expression' | 'next_run_at' | 'timezone' | 'trigger_config'>;

/**
 * The form half of a trigger type a pack adds (`automationTriggers`): it
 * reads and writes the fields the pack adds to the form
 * (`PackAutomationFormFields`).
 */
export interface TriggerForm {
  /** Its form fields as a new form holds them. */
  defaults: Partial<FormState>;
  /** Its form fields as an automation of this type sets them. */
  read(automation: Automation): Partial<FormState>;
  /** The fields its trigger is built from: an edit restates the trigger only when one changed. */
  fields: readonly (keyof FormState)[];
  /** The server's rules for it, checked before the round trip. */
  validate(form: FormState): FormProblem | null;
  /** What a create sends to say it. */
  body(form: FormState): TriggerBody;
  /** What an edit that changed one of `fields` sends, laid over what `saved` keeps. */
  update(form: FormState, initial: FormState, saved: Automation): TriggerBody;
}

/** A starting point for the form the page offers. */
export interface PackTemplate {
  id: string;
  nameKey: string;
  descriptionKey: string;
  icon: LucideIcon;
  /** Where its automation starts out running: the Chief of Staff, or a
   *  workspace the reader picks. */
  runsIn: ComposerScope;
  defaults: Partial<FormState>;
  /**
   * Where it is listed: among the templates the New automation menu offers,
   * and among the starting points the empty page lists. Each is next to the
   * blank start (`custom`), or to a template listed before it.
   */
  place: { menu: Anchor; starters: Anchor };
  /** A kind that keeps coming back, offered where nothing is set to run again. */
  recurring?: boolean;
}

/** A moment a one-time run offers in one click, after the base ones. */
export interface PackMoment {
  id: string;
  labelKey: string;
  /** The instant it names, from `now`, in the zone the run is set in. */
  at(now: Date, timeZone: string): Date;
}

/**
 * What a pack adds to the automation form, from
 * `src/packs/<name>/slots/automationForms.ts`, read on the Automations page
 * alone: the form half of each trigger type its `automationTriggers` part
 * names, its templates and its moments. UI-free, so the form's own code and
 * its tests read it without the page. `instruction` fills what a template's
 * instruction leaves open, on every save whatever the trigger, and refuses a
 * save that leaves it open.
 */
export interface AutomationFormsPart {
  kinds?: Readonly<Record<string, TriggerForm>>;
  instruction?: {
    fill(form: FormState, instruction: string): string;
    check(form: FormState): FormProblem | null;
  };
  templates?: readonly PackTemplate[];
  moments?: readonly PackMoment[];
}
