import chatParts from 'virtual:packs/chat';
import { mergeLookup } from '@/packs/merge';
import type { PackTabView } from '@/packs/slots/filePanel';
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
