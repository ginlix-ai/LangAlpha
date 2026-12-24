import cardParts from 'virtual:packs/automationCards';
import { KeyOwners } from '@/packs/merge';
import type { AutomationCardKind } from '@/packs/slots/automationCards';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { TRIGGER_CHOICES, isBaseTriggerType } from '@/pages/Automations/utils/triggerKinds';

/** The packs' words for their trigger types on the chat's cards, each for a type a pack declares. */
function mergeCardKinds(): ReadonlyMap<string, AutomationCardKind> {
  const owners = new KeyOwners('automation card kinds');
  for (const { id } of TRIGGER_CHOICES) if (isBaseTriggerType(id)) owners.claim(id, BASE_OWNER);
  const kinds = new Map<string, AutomationCardKind>();
  for (const { pack, part } of cardParts) {
    for (const [type, kind] of Object.entries(part.kinds)) {
      owners.claim(type, pack);
      if (!TRIGGER_CHOICES.some((choice) => choice.id === type)) {
        throw new PackClash(`automation card kinds: ${pack} words "${type}", which no pack declares`);
      }
      kinds.set(type, kind);
    }
  }
  return kinds;
}

const KINDS = mergeCardKinds();

/** How the cards speak of a pack's trigger type; none for a base type or one nothing words. */
export function cardKind(type: string): AutomationCardKind | undefined {
  return KINDS.get(type);
}
