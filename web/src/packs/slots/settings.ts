import type { ComponentType } from 'react';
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

/** The panel for each section the pack's `settingsMeta` adds, from `src/packs/<name>/slots/settings.ts`. */
export interface SettingsPart {
  panels: Readonly<Record<string, ComponentType>>;
}
