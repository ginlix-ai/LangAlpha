import formParts from 'virtual:packs/automationForms';
import { KeyOwners } from '@/packs/merge';
import type { AutomationFormsPart, PackMoment, PackTemplate, TriggerForm } from '@/packs/slots/automationForms';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { TRIGGER_CHOICES, isBaseTriggerType } from './triggerKinds';

/**
 * The packs' form halves by type. Every pack type the picker offers has one
 * and every one is for a type a pack declares, or the page fails here.
 */
function mergeForms(): ReadonlyMap<string, TriggerForm> {
  const owners = new KeyOwners('automation trigger forms');
  for (const { id } of TRIGGER_CHOICES) if (isBaseTriggerType(id)) owners.claim(id, BASE_OWNER);
  const forms = new Map<string, TriggerForm>();
  for (const { pack, part } of formParts) {
    for (const [type, form] of Object.entries(part.kinds ?? {})) {
      owners.claim(type, pack);
      if (!TRIGGER_CHOICES.some((choice) => choice.id === type)) {
        throw new PackClash(`automation trigger forms: ${pack} reads "${type}", which no pack declares`);
      }
      forms.set(type, form);
    }
  }
  for (const { id } of TRIGGER_CHOICES) {
    if (!isBaseTriggerType(id) && !forms.has(id)) throw new PackClash(`automation trigger forms: "${id}" is declared and no form reads it`);
  }
  return forms;
}

const FORMS = mergeForms();

/** A pack's trigger type as the form reads and writes it; none for a base type or one nothing in this build claims. */
export function triggerForm(type: string): TriggerForm | undefined {
  return FORMS.get(type);
}

/** Every pack's rule for what a template's instruction leaves open. */
export const INSTRUCTION_RULES: readonly NonNullable<AutomationFormsPart['instruction']>[] = formParts.flatMap(
  ({ part }) => (part.instruction ? [part.instruction] : []),
);

/** The packs' templates, each with its pack, in the order they list them. */
export const PACK_TEMPLATES: readonly { pack: string; template: PackTemplate }[] = formParts.flatMap(({ pack, part }) =>
  (part.templates ?? []).map((template) => ({ pack, template })),
);

/** The packs' one-click moments, each with its pack, in the order they list them. */
export const PACK_MOMENTS: readonly (PackMoment & { pack: string })[] = formParts.flatMap(({ pack, part }) =>
  (part.moments ?? []).map((moment) => ({ ...moment, pack })),
);
