/**
 * Deny-list arithmetic for the bulk scope actions. A user-tier row is active
 * in every workspace minus its `disabled_workspace_ids`; "only in X" and
 * "all workspaces" both reduce to the workspaces whose current state differs
 * from the wanted one. Stale ids naming deleted workspaces are ignored,
 * matching WorkspaceReach's counting.
 */

/** The switches that make a user-tier row active in exactly `chosen` (within
 *  the live workspaces), by workspace id. Empty = already in that state. */
export function onlyInPlan(
  disabledWorkspaceIds: readonly string[],
  liveWorkspaceIds: readonly string[],
  chosen: ReadonlySet<string>,
): Record<string, boolean> {
  const disabled = new Set(disabledWorkspaceIds);
  return Object.fromEntries(
    liveWorkspaceIds
      .filter((id) => chosen.has(id) === disabled.has(id))
      .map((id) => [id, chosen.has(id)]),
  );
}
