/**
 * Builtin MCP servers: process-global, toggled per user account-wide.
 */
import { api } from '@/api/client';

export interface BuiltinMcpServer {
  name: string;
  description: string;
  transport: string;
  enabled: boolean;
  /** Path on this origin to the server's handshake mark, else the brand its
   *  wrapper bundle wraps. Absent for our own bundles: `builtinServerMark`. */
  icon_url?: string | null;
  /** The bundle that ships this server, and whether that bundle is on: the
   *  same provenance pair a catalog row carries, so both group and explain
   *  themselves the same way. */
  plugin_name?: string | null;
  plugin_enabled?: boolean | null;
  /** Workspaces with a disable-marker for this builtin, all-scopes view only. */
  disabled_workspace_ids?: string[];
  /** Whether a workspace created later starts with it on; all-scopes view
   *  only, and absent from a server that cannot set it. */
  enabled_in_new_workspaces?: boolean;
}

export async function getBuiltinMcpServers(): Promise<{ servers: BuiltinMcpServer[] }> {
  const { data } = await api.get('/api/v1/mcp/builtin-servers', {
    params: { all_scopes: true },
  });
  return data;
}

/** Account-wide toggle: applies to every workspace, no workspace re-enable. */
export async function setBuiltinMcpServerEnabled(name: string, enabled: boolean) {
  const { data } = await api.patch(`/api/v1/mcp/builtin-servers/${name}/enabled`, { enabled });
  return data as { name: string; enabled: boolean };
}

/** What a workspace created later starts with; touches no existing one. */
export async function setBuiltinMcpServerNewWorkspaces(name: string, enabled: boolean) {
  const { data } = await api.patch(`/api/v1/mcp/builtin-servers/${name}/new-workspaces`, {
    enabled,
  });
  return data;
}
