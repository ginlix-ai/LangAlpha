import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '../lib/queryKeys';
import { rereadQueries } from '../lib/rereadQueries';

/**
 * One blast radius for every mutation that changes what an MCP row looks like:
 * `queryKeys.mcp.all`.
 *
 * A server lives on the account and every workspace lists it, so creating,
 * editing, deleting or disconnecting one, from either surface, changes the
 * catalog and each workspace's effective list at once. Invalidating only the
 * surface that asked leaves the other showing the pre-edit definition, which
 * is the drift these three different radii had already produced.
 *
 * Exported because callers outside this module need the same radius without
 * re-deciding it: a bulk MCP action on the Plugins page reaching for the
 * plugin-wide fan-out instead would drop the vault caches too, which an MCP
 * change cannot have altered.
 *
 * The radius covers the cached probe verdicts (`queryKeys.mcp.probes`) on
 * purpose: a vault mutation answers their `missing_secrets`.
 */
export function invalidateMcpFanout(qc: QueryClient) {
  qc.invalidateQueries({ queryKey: queryKeys.mcp.all });
  // Plugin cards list their still-owned components as chips, so deleting or
  // customizing a server changes what the Plugins tab should show. The
  // dependency runs one way only — the plugin fanout already invalidates this
  // key — so naming it here is what keeps the two tabs from disagreeing. Only
  // the list: the catalog beside it marks installed from plugin rows, which no
  // server or key change touches, and each read of it is the whole listing.
  qc.invalidateQueries({ queryKey: queryKeys.plugins.list() });
  // A skill that needs a server is withheld where that server is off.
  rereadQueries(qc, queryKeys.skills.all);
  // The subagents list says which preferred connectors are off or gone and
  // whether a brokerage is connected.
  qc.invalidateQueries({ queryKey: queryKeys.subagents.all });
}

/**
 * A vault write, from any surface or from a computer's `la vault`: the vault's
 * own reads, and the MCP radius, since account secrets answer `needs_secret`
 * on the catalog and every workspace list, and a settled MCP query stops
 * polling.
 */
export function invalidateVaultFanout(qc: QueryClient) {
  qc.invalidateQueries({ queryKey: queryKeys.userVault.all });
  invalidateMcpFanout(qc);
}
