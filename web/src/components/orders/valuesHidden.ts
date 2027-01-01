import { useEffect, useSyncExternalStore } from 'react';
import { useAuth } from '@/contexts/AuthContext';
import { usePreferences } from '@/hooks/usePreferences';
import { registerAuthReset } from '@/lib/authResets';
import { createEmitter } from '@/lib/emitter';
import { storageUser, useStorageUser } from '@/lib/userStorage';

/**
 * One answer per account on a device to "should amounts be readable over my shoulder",
 * not one per surface: the dashboard's eye toggle, the Orders page, an order's
 * receipt in chat and the desktop menu bar panel are the same numbers about
 * the same account on the same screen. `OrderApprovalCard` ignores it on
 * purpose: a person approving an order has to see the size and prices they
 * are approving.
 */
const VALUES_HIDDEN_KEY = 'portfolio_values_hidden';

const changes = createEmitter();

const ownKey = (userId: string) => `user:${userId}:${VALUES_HIDDEN_KEY}`;

/** Kept only in memory where site data is blocked, so the toggle still works for the session. */
const unstored = new Map<string, boolean>();
registerAuthReset(() => unstored.clear());

// `storage` carries a toggle made in another tab or window, such as the
// long-lived menu bar page, which would otherwise see it only on a reload.
// Heard for as long as the page lives: a choice that another tab could store
// outranks one this tab could not, also while nothing here shows an amount.
window.addEventListener('storage', (e) => {
  // No key at all is the whole store cleared.
  if (e.key === null) unstored.clear();
  else if (!e.key.endsWith(VALUES_HIDDEN_KEY)) return;
  else for (const userId of unstored.keys()) if (e.key === ownKey(userId)) unstored.delete(userId);
  changes.emit();
});

/**
 * What this account chose on this device, or null.
 *
 * Not through `userLocalStorage`: that hands a value from before keys were
 * scoped to the first account that reads it and deletes it, and an earlier
 * build's hide held for everyone on the device. So that one stays where it is
 * and hides for each account until the account chooses. Its 'false' says
 * nothing about the dashboard, which did not read it, and is no choice.
 */
function chosen(userId: string | null): boolean | null {
  if (!userId) return null;
  const kept = unstored.get(userId);
  if (kept !== undefined) return kept;
  try {
    const own = localStorage.getItem(ownKey(userId));
    if (own !== null) return own === 'true';
    return localStorage.getItem(VALUES_HIDDEN_KEY) === 'true' ? true : null;
  } catch {
    return null;
  }
}

function choose(userId: string | null, hidden: boolean): void {
  if (!userId) return;
  try {
    localStorage.setItem(ownKey(userId), String(hidden));
    unstored.delete(userId);
  } catch {
    unstored.set(userId, hidden);
  }
  changes.emit();
}

/** An earlier build saved the dashboard's choice to hide amounts in its widget. */
function hiddenInWidget(preferences: unknown): boolean {
  const saved = preferences as { other_preference?: { dashboard?: { widgets?: unknown } | null } | null } | null;
  const widgets = saved?.other_preference?.dashboard?.widgets;
  return Array.isArray(widgets) && widgets.some((w) => w?.config?.valuesHidden === true);
}

export function useValuesHidden(): [boolean, () => void] {
  const { userId } = useAuth();
  // A token renewal can find the next account before the page hears of it, and
  // what is read meanwhile may be either's: nothing is shown or stored then.
  const settled = useStorageUser() === userId;
  const { preferences } = usePreferences();
  const choice = useSyncExternalStore(changes.subscribe, () => chosen(userId), () => null);
  const hidden = !settled || (choice ?? hiddenInWidget(preferences));
  // Becomes the account's own choice here, so amounts stay hidden once that widget is gone.
  const carry = settled && choice === null && hidden;
  useEffect(() => {
    // Read again: another window may have shown the amounts since this render.
    if (carry && storageUser() === userId && chosen(userId) === null) choose(userId, true);
  }, [carry, userId]);
  return [hidden, () => { if (settled) choose(userId, !hidden); }];
}
