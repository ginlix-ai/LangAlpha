import type { ComponentType } from 'react';
import filePanelParts from 'virtual:packs/filePanel';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import type { PackTabKind, PackTabProps } from '@/packs/slots/filePanel';
import { tabSources } from '@/lib/tabSources';
import { BASE_TAB_KINDS } from '@/pages/ChatAgent/components/filePanel/types';

/**
 * The kinds of tab the selected packs add, with their bodies, read wherever a
 * body is drawn: the chat's file panel, or a page (`PackTabEmbed`). A kind no
 * pack registers has no entry: a stored tab of it is dropped on read, and a
 * live one (which nothing can open) shows the empty tab.
 */

interface PackTab {
  pack: string;
  kind: PackTabKind;
  Body: ComponentType<PackTabProps>;
}

function mergeTabs(): ReadonlyMap<string, PackTab> {
  const owners = new KeyOwners('file panel tab kinds');
  for (const kind of [...BASE_TAB_KINDS, 'pack']) owners.claim(kind, BASE_OWNER);
  const tabs = new Map<string, PackTab>();
  for (const { pack, part } of filePanelParts) {
    for (const [name, kind] of Object.entries(part.tabs)) {
      owners.claim(name, pack);
      const Body = Object.hasOwn(part.bodies, name) ? part.bodies[name] : undefined;
      if (!Body) throw new PackClash(`file panel tab kinds: ${pack} adds "${name}" and draws no body for it`);
      tabs.set(name, { pack, kind, Body });
    }
    for (const name of Object.keys(part.bodies)) {
      if (!Object.hasOwn(part.tabs, name)) throw new PackClash(`file panel tab bodies: ${pack} draws "${name}", which no kind of its own names`);
    }
  }
  return tabs;
}

const TABS = mergeTabs();
// The kinds' sources are a field of these parts too, claimed here so a clash fails with the rest.
tabSources();

export function packTabKind(name: string): PackTabKind | undefined {
  return TABS.get(name)?.kind;
}

/** Each registered kind's body, read as a table so a host draws the one component a kind always has. */
export const PACK_TAB_BODIES: Readonly<Record<string, ComponentType<PackTabProps>>> = Object.fromEntries(
  [...TABS].map(([name, { Body }]) => [name, Body]),
);
