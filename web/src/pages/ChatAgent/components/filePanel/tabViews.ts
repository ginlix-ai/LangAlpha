import chatParts from 'virtual:packs/chat';
import type { OfferedPacks } from '@/packs/offered';
import { mergeLookup } from '@/packs/merge';
import type { PackTabView, PackTarget } from '@/packs/slots/filePanel';
import { BASE_TAB_KINDS, isBaseTabKind, type TabKindName } from './types';

/**
 * How the chat lays out the tabs the selected packs add, read apart from the
 * panel's own chunk by whatever sizes or places the panel. A kind no pack
 * registers has none: it stands at a document's width, and an ask for it
 * opens nothing.
 */
const VIEWS = mergeLookup<PackTabView | null>(
  'file panel tab views',
  Object.fromEntries([...BASE_TAB_KINDS, 'pack'].map((kind) => [kind, null])),
  chatParts.map(({ pack, part }) => ({ pack, entries: part.tabs })),
);

/** The layout of a pack's kind of tab; none for a base kind or one nothing registers. */
export function packTabView(kind: TabKindName | null | undefined): PackTabView | undefined {
  if (!kind || isBaseTabKind(kind) || !Object.hasOwn(VIEWS, kind)) return undefined;
  return VIEWS[kind] ?? undefined;
}

/** New links follow the server's offers. Stored tabs still use the full registry above. */
export function tabForRoute(route: string, offered: OfferedPacks): PackTarget | null {
  for (const { pack, part } of chatParts) {
    if (!offered.has(pack) || !part.tabs) continue;
    for (const [packKind, view] of Object.entries(part.tabs)) {
      const ask = view.askFromRoute?.(route);
      if (ask) return { kind: 'pack', packKind, ask };
    }
  }
  return null;
}
