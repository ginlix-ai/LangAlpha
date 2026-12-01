import { Plus } from 'lucide-react';
import type { LucideIcon } from 'lucide-react';
import type { TFunction } from 'i18next';
import type { ComposerScope } from '@/components/ui/chat-input.types';
import { mergeSlot } from '@/packs/merge';
import { perOffered, type OfferedPacks } from '@/packs/offered';
import type { PackTemplate } from '@/packs/slots/automationForms';
import { ALL_WORKSPACES, INITIAL_FORM, type FormState } from './form';
import { PACK_TEMPLATES } from './triggerForms';

/** The blank start's id, or a pack's template's. */
export type TemplateId = 'custom' | (string & {});

export interface AutomationTemplate {
  id: TemplateId;
  nameKey: string;
  descriptionKey: string;
  icon: LucideIcon;
  /** Where its automation starts out running: the Chief of Staff, or a
   *  workspace the reader picks, for work that builds on files kept in one. */
  runsIn: ComposerScope;
  defaults: Partial<FormState>;
  /** Offered where nothing is set to run again. */
  recurring?: boolean;
}

const BLANK: AutomationTemplate = {
  id: 'custom',
  nameKey: 'automation:blankAutomation',
  descriptionKey: 'automation:blankAutomationDesc',
  icon: Plus,
  runsIn: 'all',
  defaults: {},
};

export interface Templates {
  /** Every starting point, in the order the New automation menu lists them: the blank start, then the packs' templates. */
  all: AutomationTemplate[];
  /** The starting points the empty page lists, blank last: a template is the easier start. */
  starterOrder: TemplateId[];
  /** The kinds that keep coming back, in the starting points' order. */
  recurring: AutomationTemplate[];
}

function templatesOf(offered: OfferedPacks): Templates {
  const packTemplates = PACK_TEMPLATES.filter(({ pack }) => offered.has(pack));
  const all = mergeSlot<AutomationTemplate>(
    'automation templates',
    [BLANK],
    packTemplates.map(({ pack, template }: { pack: string; template: PackTemplate }) => ({ pack, place: template.place.menu, entry: template })),
    (tpl) => tpl.id,
  );
  const starterOrder = mergeSlot<TemplateId>(
    'automation starters',
    [BLANK.id],
    packTemplates.map(({ pack, template }) => ({ pack, place: template.place.starters, entry: template.id })),
    (id) => id,
  );
  return { all, starterOrder, recurring: templatesById(starterOrder, all).filter((tpl) => tpl.recurring) };
}

/** The starting points the packs offered add to base's. */
export const templatesFor = perOffered(templatesOf);

const BUILD_TEMPLATES = templatesFor();

/** `Templates.all` with the build's packs. */
export const AUTOMATION_TEMPLATES: AutomationTemplate[] = BUILD_TEMPLATES.all;

/** `Templates.starterOrder` with the build's packs. */
export const STARTER_ORDER: TemplateId[] = BUILD_TEMPLATES.starterOrder;

export function templatesById(ids: TemplateId[], templates: readonly AutomationTemplate[] = AUTOMATION_TEMPLATES): AutomationTemplate[] {
  return ids.flatMap((id) => templates.filter((tpl) => tpl.id === id));
}

/** `Templates.recurring` with the build's packs. */
export const RECURRING_TEMPLATES: AutomationTemplate[] = BUILD_TEMPLATES.recurring;

/** `timezone` is the user's own zone; a template that names a zone of its
 *  own keeps it. */
export function applyTemplate(templateId: TemplateId, t: TFunction, timezone = INITIAL_FORM.timezone): FormState {
  const template = AUTOMATION_TEMPLATES.find((tpl) => tpl.id === templateId);
  const place = template?.runsIn === 'workspace' ? '' : ALL_WORKSPACES;
  if (!template || template.id === 'custom') return { ...INITIAL_FORM, timezone, place };
  // The field starts as the name the menu showed, so it reads in the
  // reader's language. The blank start's label names a choice, not an
  // automation, so it starts empty.
  return { ...INITIAL_FORM, timezone, place, ...template.defaults, name: t(template.nameKey) };
}
