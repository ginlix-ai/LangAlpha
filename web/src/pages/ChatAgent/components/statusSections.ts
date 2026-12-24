import type { ComponentType } from 'react';
import statusParts from 'virtual:packs/chatStatus';
import { offeredSlot, type OfferedPacks } from '@/packs/offered';
import type { StatusSectionProps } from '@/packs/slots/chatStatus';

/** A Status panel section: base's, or one a pack places among them. */
export interface PanelSection {
  id: string;
  Section: ComponentType<StatusSectionProps>;
}

/** The Status panel's sections, base's in their order with each offered pack's placed among them. */
export function statusSectionsFor(base: readonly PanelSection[]): (offered?: OfferedPacks) => PanelSection[] {
  return offeredSlot<PanelSection>(
    'status sections',
    base,
    statusParts.flatMap(({ pack, part }) => part.sections.map(({ place, ...entry }) => ({ pack, place, entry }))),
    (section) => section.id,
  );
}
