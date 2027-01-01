import { Blocks, HardDrive, MessagesSquare, Settings, SquarePen, Timer } from 'lucide-react';
import type { LucideIcon } from 'lucide-react';
import shellParts from 'virtual:packs/shell';
import { mergeSlot } from '@/packs/merge';
import { RESUME_CHAT } from '@/pages/ChatAgent/hooks/utils/chatSessionRestore';

export interface NavItem {
  /** Route path. */
  key: string;
  icon: LucideIcon;
  /** i18n key resolved via t(). */
  labelKey: string;
  /** Active-state strategy: 'prefix' = pathname.startsWith(key); 'exact-or-sub' = exact match or key + '/' sub-path; 'never' = an action, not a place. */
  match: 'prefix' | 'exact-or-sub' | 'never';
  /** Route state the item arrives with. */
  state?: Record<string, unknown>;
  /**
   * What has to be true before the item is drawn at all; absent = always.
   * Declared here rather than in a nav surface because three of them draw this
   * list, and a gate that lives in one is a gate the other two do not have.
   * Never a route guard: the route stays reachable by URL, and the page it
   * leads to is the one that explains an empty answer. Every feature listed
   * must be on.
   */
  requires?: readonly ('org_library' | 'drive')[];
  /** The pack that adds the item, which is drawn only while the server runs it. */
  pack?: string;
  /** A pack's own condition for drawing the item, answered by that pack's `useGates`. */
  gate?: { pack: string; name: string };
  /** The draft this page's own composer keeps, which the item points at while you are elsewhere. */
  draftKey?: string;
}

const BASE_NAV_ITEMS: NavItem[] = [
  { key: '/chat', icon: MessagesSquare, labelKey: 'sidebar.chatAgent', match: 'prefix', state: RESUME_CHAT },
  { key: '/automations', icon: Timer, labelKey: 'sidebar.automations', match: 'exact-or-sub' },
  { key: '/plugins', icon: Blocks, labelKey: 'sidebar.plugins', match: 'exact-or-sub' },
  // The knowledge bases are spaces of the Drive, picked from its space menu.
  { key: '/drive', icon: HardDrive, labelKey: 'sidebar.drive', match: 'exact-or-sub', requires: ['drive'] },
];

// Single source of truth for primary navigation (rail + mobile tab bar).
export const NAV_ITEMS: NavItem[] = mergeSlot(
  'nav items',
  BASE_NAV_ITEMS,
  shellParts.flatMap(({ pack, part }) =>
    (part.nav ?? []).map(({ place, gate, ...item }) => ({
      pack,
      place,
      entry: gate ? { ...item, pack, gate: { pack, name: gate } } : { ...item, pack },
    })),
  ),
  (item) => item.key,
);

// Listed apart because only some surfaces show it: the mobile tab bar and the
// desktop top bar do, the sidebar reaches Settings through its account menu.
export const SETTINGS_ITEM: NavItem = {
  key: '/settings',
  icon: Settings,
  labelKey: 'sidebar.settings',
  match: 'exact-or-sub',
};

// Where the desktop's lists put the chat item: an action that starts one,
// never marked as the page you are on.
export const NEW_CHAT_ITEM: NavItem = {
  key: '/chat',
  icon: SquarePen,
  labelKey: 'sidebar.newChat',
  match: 'never',
};
