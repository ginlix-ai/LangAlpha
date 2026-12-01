import type { ComponentType } from 'react';
import pluginsParts from 'virtual:packs/plugins';
import { KeyOwners } from '@/packs/merge';
import { PackClash } from '@/packs/types';
import type { PluginBlockPlace, ServerSwitches, ToolBadge } from '@/packs/slots/plugins';

const BLOCK_PLACES = { brokeragesAside: true } satisfies Record<PluginBlockPlace, true>;

function merge() {
  const badgeKeys = new KeyOwners('tool badges');
  const switchKeys = new KeyOwners('server switches');
  const places = new KeyOwners('plugin blocks');
  const toolBadges: ToolBadge[] = [];
  const serverSwitches: ServerSwitches[] = [];
  const blocks: Partial<Record<PluginBlockPlace, ComponentType>> = {};
  for (const { pack, part } of pluginsParts) {
    for (const badge of part.toolBadges ?? []) {
      badgeKeys.claim(badge.key, pack);
      toolBadges.push(badge);
    }
    for (const switches of part.serverSwitches ?? []) {
      switchKeys.claim(switches.key, pack);
      serverSwitches.push(switches);
    }
    for (const [place, Block] of Object.entries(part.blocks ?? {})) {
      if (!Block) continue;
      if (!Object.hasOwn(BLOCK_PLACES, place)) throw new PackClash(`plugin blocks: ${pack} draws a block at "${place}", which the page does not have`);
      places.claim(place, pack);
      blocks[place as PluginBlockPlace] = Block;
    }
  }
  return { toolBadges, serverSwitches, blocks };
}

const merged = merge();

/** The selected packs' badges on a tool's row, in `VITE_PACKS` order. */
export const TOOL_BADGES: readonly ToolBadge[] = merged.toolBadges;

/** The selected packs' rows under a server's row-wide switches, in `VITE_PACKS` order. */
export const SERVER_SWITCHES: readonly ServerSwitches[] = merged.serverSwitches;

/** The block a selected pack draws at each place, where one does. */
export const PLUGIN_BLOCKS: Readonly<Partial<Record<PluginBlockPlace, ComponentType>>> = merged.blocks;
