import type { ComponentType, ReactNode } from 'react';
import type { FormPatch, FormState } from '@/pages/Automations/utils/form';
import type { Automation } from '@/types/automation';

/** Where one automation of a pack's type stands now, read live while the page is open. */
export interface TriggerReading {
  /** How far it is from going off, in words; '' while nothing can be said. */
  distance: string;
  /** The reading has answered, so an empty `distance` means there is none. */
  settled: boolean;
  /** Drawn under the distance where there is room; null for nothing. */
  meter: ReactNode;
  /** Said in the meter's place when there is nothing to measure; null for nothing. */
  note: string | null;
}

/** How the Automations page draws one trigger type a pack adds. */
export interface TriggerView {
  /** Its mark in the trigger picker and on a template's cadence. */
  Mark: ComponentType;
  /** Written under its mark on a template's cadence. */
  cadenceKey: string;
  /** The fields under the picker while the form is set to it. */
  Fields: ComponentType<{ form: FormState; patch: FormPatch }>;
  /** The line under those fields, saying what they add up to. */
  Readout: ComponentType<{ form: FormState }>;
  /**
   * Rows in the form's folded options, after delivery. `idPrefix` is the
   * folded part's own, which its ids start with.
   */
  MoreRows?: ComponentType<{ form: FormState; patch: FormPatch; idPrefix: string }>;
}

/**
 * What a pack draws on the Automations page, from
 * `src/packs/<name>/slots/automations.ts(x)`, read in that page's chunk alone:
 * each of its trigger types' view, by the type its `automationTriggers` part
 * names, and the live readings of the automations on screen, called on every
 * render of the page, as hooks are, and whether or not the server runs the
 * pack: a query they make takes `enabled` from `useSettledServerPacks()`.
 */
export interface AutomationsPart {
  views: Readonly<Record<string, TriggerView>>;
  useReadings?(automations: readonly Automation[]): ReadonlyMap<string, TriggerReading>;
}
