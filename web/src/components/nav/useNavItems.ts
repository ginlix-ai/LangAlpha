import { useMemo } from 'react';
import { usePackGates } from 'virtual:packs/shell';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useServerPacks } from '@/hooks/useServerPacks';
import type { AllPackGates, PackGates } from '@/packs/slots/shell';
import { NAV_ITEMS, NEW_CHAT_ITEM, type NavItem } from './navItems';

const NO_GATES: PackGates = {};

/**
 * Each pack's answers to its gates, for the packs the server runs only: a
 * pack it does not run has no entry, so whatever it adds to the shell (nav
 * items, menu commands) is not offered, as a gate answered `false` is not.
 */
export function useShellGates(): AllPackGates {
  const declared = usePackGates();
  const offered = useServerPacks();
  return useMemo(
    () => Object.fromEntries(Object.entries(declared).flatMap(([pack, gates]) => (offered.has(pack) ? [[pack, gates ?? NO_GATES]] : []))),
    [declared, offered],
  );
}

/**
 * The primary nav items this user can see, in NAV_ITEMS order.
 *
 * An item that names a feature (the Drive, the organization library) is
 * offered where that feature is on, read off the flags, which fail closed
 * while they load.
 *
 * An item a pack adds is offered only while the server runs the pack, and
 * one the pack gates on the pack's answer. A gated item is drawn
 * only on a settled `true`, so the loading answer hides it: an entry that
 * appears a beat after the shell has painted reads as the app changing its
 * mind, and the route behind it is reachable by URL anyway.
 */
export function useNavItems(): NavItem[] {
  const gates = useShellGates();
  const { data: features } = useFeatures();
  return useMemo(
    () =>
      NAV_ITEMS.filter((item) => {
        if (item.pack !== undefined && gates[item.pack] === undefined) return false;
        if (item.gate) return gates[item.gate.pack]?.[item.gate.name] === true;
        if (!item.requires) return true;
        return item.requires.every((feature) => isFeatureEnabled(features, feature));
      }),
    [gates, features],
  );
}

/**
 * The places the desktop offers, in one order for the sidebar and the new-tab
 * menu: a new chat first, where the chat item would be, then the other pages.
 */
export function useDesktopNavItems(): NavItem[] {
  const items = useNavItems();
  return useMemo(() => [NEW_CHAT_ITEM, ...items.filter((item) => item.key !== NEW_CHAT_ITEM.key)], [items]);
}
