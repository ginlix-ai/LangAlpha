import viewParts from 'virtual:packs/automations';
import { KeyOwners } from '@/packs/merge';
import type { TriggerReading, TriggerView } from '@/packs/slots/automations';
import { BASE_OWNER, PackClash } from '@/packs/types';
import type { Automation } from '@/types/automation';
import { TRIGGER_CHOICES, isBaseTriggerType } from './utils/triggerKinds';

/**
 * The packs' trigger views by type. Every pack type the picker offers has
 * one and every view draws a type a pack declares, or the page fails here.
 */
function mergeViews(): ReadonlyMap<string, TriggerView> {
  const owners = new KeyOwners('automation trigger views');
  for (const { id } of TRIGGER_CHOICES) if (isBaseTriggerType(id)) owners.claim(id, BASE_OWNER);
  const views = new Map<string, TriggerView>();
  for (const { pack, part } of viewParts) {
    for (const [type, view] of Object.entries(part.views)) {
      owners.claim(type, pack);
      if (!TRIGGER_CHOICES.some((choice) => choice.id === type)) {
        throw new PackClash(`automation trigger views: ${pack} draws "${type}", which no pack declares`);
      }
      views.set(type, view);
    }
  }
  for (const { id } of TRIGGER_CHOICES) {
    if (!isBaseTriggerType(id) && !views.has(id)) throw new PackClash(`automation trigger views: "${id}" is declared and nothing draws it`);
  }
  return views;
}

const VIEWS = mergeViews();

/** How a pack's trigger type is drawn; none for a base type or one nothing in this build claims. */
export function triggerView(type: string): TriggerView | undefined {
  return VIEWS.get(type);
}

const NO_READINGS: ReadonlyMap<string, TriggerReading> = new Map();

type UseReadings = (automations: readonly Automation[]) => ReadonlyMap<string, TriggerReading>;

/**
 * Every pack's live readings in one map, by automation id. The list of hooks
 * is fixed for the build, so every render calls the same hooks in the same order.
 */
export const usePackReadings: UseReadings = viewParts
  .flatMap(({ part }) => (part.useReadings ? [part.useReadings] : []))
  .reduce<UseReadings>(
    (useBefore, useNext) =>
      function useChained(automations) {
        const before = useBefore(automations);
        const next = useNext(automations);
        return before.size === 0 ? next : new Map([...before, ...next]);
      },
    function useNone() {
      return NO_READINGS;
    },
  );
