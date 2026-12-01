import triggerParts from 'virtual:packs/automationTriggers';
import { KeyOwners, mergeSlot } from '@/packs/merge';
import type { TriggerKindEntry } from '@/packs/slots/automationTriggers';
import { BASE_OWNER } from '@/packs/types';
import { offeredParts, perOffered, type OfferedPacks } from '@/packs/offered';
import type { BaseTriggerType } from '@/types/automation';

/** A choice in the trigger picker, in its order. */
export interface TriggerChoice {
  id: string;
  labelKey: string;
}

/** The server's own types, which base reads and writes itself. */
const BASE_CHOICES: readonly (TriggerChoice & { id: BaseTriggerType })[] = [
  { id: 'cron', labelKey: 'automation:triggerSchedule' },
  { id: 'once', labelKey: 'automation:once' },
];

function mergeKinds(): ReadonlyMap<string, TriggerKindEntry> {
  const owners = new KeyOwners('automation trigger types');
  for (const { id } of BASE_CHOICES) owners.claim(id, BASE_OWNER);
  const kinds = new Map<string, TriggerKindEntry>();
  for (const { pack, part } of triggerParts) {
    for (const [type, entry] of Object.entries(part.kinds)) {
      owners.claim(type, pack);
      kinds.set(type, entry);
    }
  }
  return kinds;
}

const KINDS = mergeKinds();

/**
 * The types the picker offers for a new automation with these packs offered,
 * base's and theirs, in the order it lists them. An automation of another
 * pack's type still reads and draws as its type.
 */
export const triggerChoicesFor = perOffered((offered: OfferedPacks): readonly TriggerChoice[] => mergeSlot(
  'automation trigger picker',
  BASE_CHOICES,
  offeredParts(triggerParts, offered).flatMap(({ pack, part }) =>
    Object.entries(part.kinds).map(([id, kind]) => ({ pack, place: kind.place, entry: { id, labelKey: kind.labelKey } })),
  ),
  (choice) => choice.id,
));

/** Every type the build's picker could offer, base's and the packs', in the order it lists them. */
export const TRIGGER_CHOICES: readonly TriggerChoice[] = triggerChoicesFor();

/** A pack's trigger type by its name; none for a base type or one nothing in this build claims. */
export function triggerKind(type: string): TriggerKindEntry | undefined {
  return KINDS.get(type);
}

/** Whether base reads and writes this type itself. */
export function isBaseTriggerType(type: string): type is BaseTriggerType {
  return BASE_CHOICES.some((choice) => choice.id === type);
}

/** An automation of this type waits on something other than the clock. */
export function listens(type: string): boolean {
  return !!KINDS.get(type)?.listens;
}
