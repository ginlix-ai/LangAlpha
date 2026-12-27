import { apiErrorStatus } from '@/api/errors';
import { api } from '@/api/client';
import type { BotSettings, MembersView, WorkspaceEdits, SharedWorkspaceCreate, SharedWorkspaceEntry, SharedWorkspaceList, TeamView } from '@/types/sharedWorkspaces';

const BASE = '/api/v1/shared-workspaces';
const members = (workspaceId: string) => `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/members`;

export async function listSharedWorkspaces(): Promise<SharedWorkspaceList> {
  const { data } = await api.get<SharedWorkspaceList>(BASE);
  return data;
}

export async function createSharedWorkspace(body: SharedWorkspaceCreate): Promise<SharedWorkspaceEntry> {
  const { data } = await api.post<SharedWorkspaceEntry>(BASE, body);
  return data;
}

export async function getMembers(workspaceId: string): Promise<MembersView> {
  const { data } = await api.get<MembersView>(members(workspaceId));
  return data;
}

export async function saveWorkspaceEdits(workspaceId: string, edits: WorkspaceEdits): Promise<MembersView | null | undefined> {
  const { data, status } = await api.put<MembersView | null>(members(workspaceId), edits);
  // A committed save without a refreshed view is distinct from losing access.
  return status === 204 ? undefined : data;
}

/** For an organization admin who is not a manager, whom the server lets
 *  through only when the body sets nothing but the bot fields. */
export async function saveBotSettings(workspaceId: string, settings: BotSettings): Promise<MembersView | null | undefined> {
  const { data, status } = await api.patch<MembersView | null>(members(workspaceId), settings);
  return status === 204 ? undefined : data;
}

/** The team the workspace names and its people, read from the auth service
 *  when asked. Fails (503) when that service cannot say. */
export async function getTeam(workspaceId: string, teamId: string): Promise<TeamView> {
  const { data } = await api.get<TeamView>(`/api/v1/workspaces/${encodeURIComponent(workspaceId)}/team`, { params: { team_id: teamId } });
  return data;
}

/** Remove a member, or leave when `userId` is the caller's own. */
export async function transferAndLeave(workspaceId: string, successorId: string, revision: number): Promise<void> {
  await api.post(`${members(workspaceId)}/transfer-and-leave`, { successor_id: successorId, access_revision: revision });
}

export async function removeMember(workspaceId: string, userId: string): Promise<void> {
  await api.delete(`${members(workspaceId)}/${encodeURIComponent(userId)}`);
}

/** Where a shared workspace this page held stands now: whether it was
 *  deleted, or the caller no longer reaches it (said as ``gone`` for anyone
 *  who would otherwise learn whether it still exists). */
export type SharedStanding = 'active' | 'deleted' | 'gone';

export async function getSharedStanding(workspaceId: string): Promise<SharedStanding> {
  const { data } = await api.get<{ state: SharedStanding }>(`${BASE}/${encodeURIComponent(workspaceId)}/standing`);
  return data.state;
}

export interface DirectoryPerson {
  user_id: string;
  name: string | null;
  email: string | null;
  active?: boolean;
}

export async function workspacePeople(teamIds: string[]): Promise<DirectoryPerson[]> {
  const base = '/api/auth/org/teams';
  try {
    const { data } = await api.get<{ people: DirectoryPerson[] }>(`${base}/people`);
    return data.people;
  } catch (err) {
    if (apiErrorStatus(err) !== 403) throw err;
  }

  // Members without directory access can still search their own team rosters.
  const results = await Promise.allSettled(teamIds.map((id) =>
    api.get<{ roster: DirectoryPerson[] }>(`${base}/${encodeURIComponent(id)}`)));
  if (results.length && results.every((result) => result.status === 'rejected')) {
    throw results[0].reason;
  }
  return results.flatMap((result) => result.status === 'fulfilled' ? result.value.data.roster : []);
}
