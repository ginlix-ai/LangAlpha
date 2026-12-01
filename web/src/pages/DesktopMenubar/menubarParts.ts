/**
 * The menu bar page's sections and the selected packs' parts around them.
 * Base draws the agent section; the rest of the shell's section ids are a
 * pack's to draw, and one nobody draws is skipped.
 */
import type { ComponentType } from 'react';
import menubarParts from 'virtual:packs/menubar';
import type { PanelSectionId } from '@/lib/desktop';
import { mergeLookup } from '@/packs/merge';
import { AgentSection } from './AgentSection';
import type { SectionProps } from './panelContext';

type Sections = Readonly<Record<string, ComponentType<SectionProps>>>;

const SECTIONS: Sections = mergeLookup<ComponentType<SectionProps>>(
  'menu bar sections',
  { agent: AgentSection },
  menubarParts.map(({ pack, part }) => ({ pack, entries: part.sections as Sections | undefined })),
);

/** What goes around the panel, the first pack's outermost. */
export const MENUBAR_PROVIDERS = menubarParts.flatMap(({ part }) => part.Provider ?? []);

/** The footer's parts, between the open button and the settings button, by pack. */
export const MENUBAR_FOOTERS = menubarParts.flatMap(({ pack, part }) => (part.Footer ? [{ pack, Footer: part.Footer }] : []));

/** What sets the lines beside the icon, by pack. */
export const MENUBAR_TRAYS = menubarParts.flatMap(({ pack, part }) => (part.Tray ? [{ pack, Tray: part.Tray }] : []));

export function menubarSection(id: PanelSectionId): ComponentType<SectionProps> | null {
  return Object.hasOwn(SECTIONS, id) ? SECTIONS[id] : null;
}
