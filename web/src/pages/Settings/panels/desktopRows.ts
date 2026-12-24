/**
 * The rows of the Desktop app section's menu bar and panel groups, base's
 * and each pack's in order, for the packs offered. Base draws its own by id;
 * a pack's row is drawn, as base's are, only while the menu bar icon is on.
 */
import type { ComponentType } from 'react';
import settingsParts from 'virtual:packs/settings';
import type { Placed } from '@/packs/merge';
import { offeredSlot, perOffered, type OfferedPacks } from '@/packs/offered';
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

function rowsOf(group: Group): (offered?: OfferedPacks) => DesktopRow[] {
  const placed: Placed<DesktopRow>[] = settingsParts.flatMap(({ pack, part }) =>
    (part.desktopRows ?? []).filter((row) => row.group === group).map(({ id, place, Row }) => ({ pack, place, entry: { id, Row } })),
  );
  return offeredSlot(`desktop ${group} rows`, BASE_ROWS[group], placed, (row) => row.id);
}

const menubarRowsFor = rowsOf('menubar');
const panelRowsFor = rowsOf('panel');

/** The menu bar and panel groups' rows with these packs offered. */
export const desktopRowsFor = perOffered((offered): Record<Group, readonly DesktopRow[]> => ({
  menubar: menubarRowsFor(offered),
  panel: panelRowsFor(offered),
}));

/** The searchable settings the packs' rows draw, all under the icon. */
export const PACK_ROW_ANCHORS: readonly string[] = settingsParts.flatMap(({ part }) =>
  (part.desktopRows ?? []).flatMap((row) => (row.anchor ? [row.anchor] : [])),
);
