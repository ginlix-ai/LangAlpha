/**
 * The rows of the Desktop app section's menu bar and panel groups, base's
 * and each selected pack's in order. Base draws its own by id; a pack's row
 * is drawn, as base's are, only while the menu bar icon is on.
 */
import type { ComponentType } from 'react';
import settingsParts from 'virtual:packs/settings';
import { mergeSlot, type Placed } from '@/packs/merge';
import type { DesktopRowProps } from '@/packs/slots/settings';

export interface DesktopRow {
  id: string;
  /** A pack's row; base's own are drawn by the panel. */
  Row?: ComponentType<DesktopRowProps>;
}

type Group = 'menubar' | 'panel';

const BASE_ROWS: Record<Group, readonly DesktopRow[]> = {
  menubar: [{ id: 'icon' }, { id: 'style' }, { id: 'logo' }, { id: 'shortcut' }],
  panel: [{ id: 'sections' }],
};

function rowsOf(group: Group): DesktopRow[] {
  const placed: Placed<DesktopRow>[] = settingsParts.flatMap(({ pack, part }) =>
    (part.desktopRows ?? []).filter((row) => row.group === group).map(({ id, place, Row }) => ({ pack, place, entry: { id, Row } })),
  );
  return mergeSlot(`desktop ${group} rows`, BASE_ROWS[group], placed, (row) => row.id);
}

export const MENUBAR_ROWS: readonly DesktopRow[] = rowsOf('menubar');
export const PANEL_ROWS: readonly DesktopRow[] = rowsOf('panel');

/** The searchable settings the packs' rows draw, all under the icon. */
export const PACK_ROW_ANCHORS: readonly string[] = settingsParts.flatMap(({ part }) =>
  (part.desktopRows ?? []).flatMap((row) => (row.anchor ? [row.anchor] : [])),
);
