/** What has a row off before any workspace has a say: its own switch, or its plugin's. */
export type ScopeOff = 'self' | 'plugin' | null;

/**
 * Why a row's scope checklist locks, as the control says it. The plugin wins
 * over the row's own switch: with the plugin off, switching the row on would
 * leave it just as off, so that is not the step to point at.
 */
export function scopeOff(row: {
  enabled?: boolean | null;
  plugin_enabled?: boolean | null;
}): ScopeOff {
  if (row.plugin_enabled === false) return 'plugin';
  return row.enabled ? null : 'self';
}

/**
 * Whether a row's per-workspace switches are locked, from its *effective*
 * state.
 *
 * A workspace can add a deny-marker for anything, but removing one goes
 * through a re-enable that 409s whenever the account tier already subtracts
 * the row: by its own switch, or by the package that ships it being off.
 * Reading only `enabled` leaves an interactive control that can make a change
 * it cannot take back.
 */
export function scopeLocked(row: Parameters<typeof scopeOff>[0]): boolean {
  return scopeOff(row) !== null;
}
