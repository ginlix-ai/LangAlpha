import type { ComponentType } from 'react';
import filePanelParts from 'virtual:packs/filePanel';
import { KeyOwners, type Placed } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { offeredSlot, type OfferedPacks } from '@/packs/offered';
import type { PackLauncher, PackTabKind, PackTabProps } from '@/packs/slots/filePanel';
import { tabSources } from '@/lib/tabSources';
import { BASE_TAB_KINDS } from './types';

/**
 * The kinds of tab the selected packs add to the file panel, with their bodies
 * and launchers. A kind no pack registers has no entry: a stored tab of it is
 * dropped on read, and a live one (which nothing can open) shows the empty tab.
 */

interface PackTab {
  kind: PackTabKind;
  Body: ComponentType<PackTabProps>;
}

/** The launchers the panel offers itself, every one keyed, and the live views among them in order. */
const BASE_LAUNCHERS = ['files', 'memory', 'memo', 'drive', 'status', 'browser'] as const;
const BASE_LIVE_VIEWS = ['browser'] as const;

function mergeTabs(): ReadonlyMap<string, PackTab> {
  const owners = new KeyOwners('file panel tab kinds');
  for (const kind of [...BASE_TAB_KINDS, 'pack']) owners.claim(kind, BASE_OWNER);
  const tabs = new Map<string, PackTab>();
  for (const { pack, part } of filePanelParts) {
    for (const [name, kind] of Object.entries(part.tabs)) {
      owners.claim(name, pack);
      const Body = Object.hasOwn(part.bodies, name) ? part.bodies[name] : undefined;
      if (!Body) throw new PackClash(`file panel tab kinds: ${pack} adds "${name}" and draws no body for it`);
      tabs.set(name, { kind, Body });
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

/** Each registered kind's body, read as a table so the panel draws the one component a kind always has. */
export const PACK_TAB_BODIES: Readonly<Record<string, ComponentType<PackTabProps>>> = Object.fromEntries(
  [...TABS].map(([name, { Body }]) => [name, Body]),
);

/** A live view in the order the panel offers them: the browser's own place, or a pack's launcher. */
export type LiveView = { base: (typeof BASE_LIVE_VIEWS)[number] } | { pack: PackLauncher };

function placedLaunchers(): Placed<LiveView>[] {
  const owners = new KeyOwners('file panel launchers');
  for (const key of BASE_LAUNCHERS) if (!(BASE_LIVE_VIEWS as readonly string[]).includes(key)) owners.claim(key, BASE_OWNER);
  return filePanelParts.flatMap(({ pack, part }) => (part.launchers ?? []).map((launcher) => {
    owners.claim(launcher.key, pack);
    if (!Object.hasOwn(part.tabs, launcher.kind)) {
      throw new PackClash(`file panel launchers: ${pack}'s "${launcher.key}" opens "${launcher.kind}", which no kind of its own names`);
    }
    return { pack, place: launcher.place, entry: { pack: launcher } as LiveView };
  }));
}

/** The live views offered with these packs: a pack's launcher only while the server runs it. */
export const liveViewsFor: (offered?: OfferedPacks) => readonly LiveView[] = offeredSlot<LiveView>(
  'file panel launchers',
  BASE_LIVE_VIEWS.map((key) => ({ base: key })),
  placedLaunchers(),
  (view) => ('base' in view ? view.base : view.pack.key),
);
