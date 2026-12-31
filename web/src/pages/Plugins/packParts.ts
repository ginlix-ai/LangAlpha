import type { ComponentType } from 'react';
import pluginsParts from 'virtual:packs/plugins';
import { KeyOwners } from '@/packs/merge';
import { offeredParts, perOffered, type OfferedPacks } from '@/packs/offered';
import { PackClash } from '@/packs/types';
import type { BrokerageTab, PluginBlockPlace, ServerSwitches, ToolBadge } from '@/packs/slots/plugins';
import { CONNECTIONS_VIEW } from './utils/detailParam';

const BLOCK_PLACES = { brokeragesAside: true, brokeragesLine: true } satisfies Record<PluginBlockPlace, true>;

export interface OwnedBrokerageTab extends BrokerageTab {
  /** Whose gates answer for it. */
  pack: string;
}

function merge(offered: OfferedPacks) {
  const badgeKeys = new KeyOwners('tool badges');
  const switchKeys = new KeyOwners('server switches');
  const places = new KeyOwners('plugin blocks');
  const tabIds = new KeyOwners('brokerage tabs');
  tabIds.claim(CONNECTIONS_VIEW, 'base');
  const brokerageTabs: OwnedBrokerageTab[] = [];
  const toolBadges: ToolBadge[] = [];
  const serverSwitches: ServerSwitches[] = [];
  const blocks: Partial<Record<PluginBlockPlace, ComponentType>> = {};
  for (const { pack, part } of offeredParts(pluginsParts, offered)) {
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
    for (const tab of part.brokerageTabs ?? []) {
      tabIds.claim(tab.id, pack);
      brokerageTabs.push({ ...tab, pack });
    }
  }
  return { toolBadges, serverSwitches, blocks, brokerageTabs };
}

export interface PluginParts {
  /** The packs' badges on a tool's row, in `VITE_PACKS` order. */
  toolBadges: readonly ToolBadge[];
  /** The packs' rows under a server's row-wide switches, in `VITE_PACKS` order. */
  serverSwitches: readonly ServerSwitches[];
  /** The block a pack draws at each place, where one does. */
  blocks: Readonly<Partial<Record<PluginBlockPlace, ComponentType>>>;
  /** The packs' tabs of the Brokerages section, in `VITE_PACKS` order. */
  brokerageTabs: readonly OwnedBrokerageTab[];
}

/** What the packs offered add to the Plugins page. */
export const pluginPartsFor: (offered?: OfferedPacks) => PluginParts = perOffered(merge);
