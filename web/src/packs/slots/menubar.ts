import type { ComponentType, ReactNode } from 'react';
import type { PanelSectionId } from '@/lib/desktop';
import type { SectionProps } from '@/pages/DesktopMenubar/panelContext';

export interface MenubarProviderProps {
  /** The panel is on screen: the shell hides its window whenever it closes. */
  active: boolean;
  /** The sections the panel draws, in order. */
  shown: readonly PanelSectionId[];
  children?: ReactNode;
}

/**
 * What a pack adds to the desktop shell's menu bar page
 * (`/desktop/menubar`), from `src/packs/<name>/slots/menubar.ts(x)`. Read in
 * that page's own chunk alone.
 *
 * The section ids are the shell's (`PanelSectionId`), which the stored
 * settings list in order; a section no one draws is skipped. `Provider` goes
 * around the panel, its footer included. `Footer` is drawn in the footer
 * between the open button and the settings button. `Tray` is mounted while
 * someone is signed in and is what sets the lines beside the icon
 * (`setTrayItems`); with none, the page sets none.
 */
export interface MenubarPart {
  sections?: { readonly [K in PanelSectionId]?: ComponentType<SectionProps> };
  Provider?: ComponentType<MenubarProviderProps>;
  Footer?: ComponentType<{ active: boolean }>;
  Tray?: ComponentType;
}
