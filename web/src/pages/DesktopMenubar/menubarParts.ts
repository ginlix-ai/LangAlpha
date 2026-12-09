/**
 * The menu bar page's sections and the selected packs' parts around them.
 * Base draws the agent section; the rest of the shell's section ids are a
 * pack's to draw, and one nobody draws is skipped.
 */
import type { ComponentType } from 'react';
import menubarParts from 'virtual:packs/menubar';
import type { PanelSectionId } from '@/lib/desktop';
import { mergeLookup } from '@/packs/merge';
import { offeredParts, perOffered, type OfferedPacks } from '@/packs/offered';
import { AgentSection } from './AgentSection';
import type { SectionProps } from './panelContext';

type Sections = Readonly<Record<string, ComponentType<SectionProps>>>;

function partsOf(offered: OfferedPacks) {
  const parts = offeredParts(menubarParts, offered);
  return {
    sections: mergeLookup<ComponentType<SectionProps>>(
      'menu bar sections',
      { agent: AgentSection },
      parts.map(({ pack, part }) => ({ pack, entries: part.sections as Sections | undefined })),
    ),
    providers: parts.flatMap(({ part }) => part.Provider ?? []),
    footers: parts.flatMap(({ pack, part }) => (part.Footer ? [{ pack, Footer: part.Footer }] : [])),
    trays: parts.flatMap(({ pack, part }) => (part.Tray ? [{ pack, Tray: part.Tray }] : [])),
  };
}

/**
 * What the packs offered add to the menu bar: sections by the shell's ids,
 * providers around the panel, footers and the tray lines, each in
 * `VITE_PACKS` order. A section nothing offers is skipped.
 */
export const menubarPartsFor = perOffered(partsOf);

export function menubarSection(id: PanelSectionId, offered?: OfferedPacks): ComponentType<SectionProps> | null {
  const { sections } = menubarPartsFor(offered);
  return Object.hasOwn(sections, id) ? sections[id] : null;
}
