import type { ComponentType } from 'react';
import type { DesktopSettingsPatch, DesktopSettingsView } from '@/lib/desktop';
import type { SectionMeta, SettingEntry, SettingsGroupId } from '@/pages/Settings/sections';
import type { Anchor } from '../types';

export interface PackSection extends SectionMeta {
  /** The rail group it is drawn in. */
  group: SettingsGroupId;
  /** Next to a section of that group, base's or an earlier pack's. */
  place: Anchor;
  /** The account portal's own pages join the group after this section rather than where base puts them. */
  portalAnchor?: true;
}

export interface PackSetting extends SettingEntry {
  /** Among the searchable settings, next to one by its id; the command palette lists them in this order. */
  place: Anchor;
}

/**
 * What a pack adds to Settings' navigation and search, from
 * `src/packs/<name>/slots/settingsMeta.ts`. Small data the command palette
 * reads as well as the page, so it stays apart from the panels.
 */
export interface SettingsMetaPart {
  sections?: Readonly<Record<string, PackSection>>;
  settings?: Readonly<Record<string, PackSetting>>;
}

export interface DesktopRowProps {
  /** The view the shell sent last. */
  settings: DesktopSettingsView;
  /** Writes a patch to the shell, one level deep; the view follows. */
  save: (patch: DesktopSettingsPatch) => void;
}

/**
 * A row a pack adds to the Desktop app section's menu bar group or panel
 * group. Both are drawn only while the menu bar icon is on, and so are the
 * pack's rows.
 */
export interface PackDesktopRow {
  id: string;
  group: 'menubar' | 'panel';
  /** Next to a row of that group by id, base's (`icon`, `style`, `logo`, `shortcut`; `sections`) or an earlier pack's. */
  place: Anchor;
  /** The searchable setting the row draws, so a search for it with the icon off opens on the icon's switch. */
  anchor?: string;
  Row: ComponentType<DesktopRowProps>;
}

/**
 * The panel for each section the pack's `settingsMeta` adds, and the rows it
 * adds to base's Desktop app section, from `src/packs/<name>/slots/settings.ts`.
 */
export interface SettingsPart {
  panels: Readonly<Record<string, ComponentType>>;
  desktopRows?: readonly PackDesktopRow[];
}
