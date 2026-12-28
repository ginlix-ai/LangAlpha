/**
 * Which workspaces an account's connector or skill is on in, saved as one
 * choice: every switch it names and the default for new workspaces, or none.
 */
import { api } from '@/api/client';

/** What the choice is about. A brokerage is a `server`: its row is one. */
export type SelectionKind = 'builtin' | 'server' | 'skill';

export interface WorkspaceSelection {
  /** Only the workspaces to change, by id; one left out keeps its switch. */
  workspaces?: Record<string, boolean>;
  /** Whether workspaces created later start with it on. */
  new_workspaces?: boolean;
}

const ROUTE: Record<SelectionKind, string> = {
  builtin: '/api/v1/mcp/builtin-servers',
  server: '/api/v1/mcp/servers',
  skill: '/api/v1/skills',
};

export async function saveWorkspaceSelection(
  kind: SelectionKind,
  name: string,
  selection: WorkspaceSelection,
): Promise<void> {
  await api.patch(`${ROUTE[kind]}/${encodeURIComponent(name)}/workspaces`, selection);
}
