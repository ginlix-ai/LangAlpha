import { useMemo } from 'react';
import { replaceEqualDeep, useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import { apiErrorObject } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import {
  createSharedWorkspace, getMembers, getTeam, listSharedWorkspaces, removeMember, saveBotSettings, saveWorkspaceEdits, transferAndLeave,
} from '@/api/sharedWorkspaces';
import type {
  BotSettings, MembersView, SharedMember, WorkspaceEdits, ShareOut, SharedWorkspaceCreate, SharedWorkspaceEntry, TeamPerson,
} from '@/types/sharedWorkspaces';
import { capabilitiesOf, type WorkspaceCapabilities } from '@/lib/workspaceCapabilities';
import { rereadRules } from '@/lib/ruleRefusal';
import { sharedRefusal } from '@/lib/sharedWorkspaceRefusal';
import { useFeatureEnabled, useFeatures } from './useFeatures';
import { useUser } from './useUser';
import { useAccount } from './useAccount';

/** Whether shared workspaces are on for this account: an active member of an
 *  organization granted them. Off while the flags load, so nothing flashes in,
 *  and off for a suspended account, which reaches none. */
export function useSharedWorkspacesEnabled(): boolean {
  const flag = useFeatureEnabled('shared_workspaces');
  const { organization, suspended } = useAccount();
  return flag && !!organization?.id && !suspended;
}

/** The caller's shared workspaces and whether they may create one. Read again
 *  on focus: who is in a workspace is changed by other people, and a member
 *  removed from one should find it gone. */
export function useSharedWorkspaces() {
  const enabled = useSharedWorkspacesEnabled();
  const query = useQuery({
    queryKey: queryKeys.sharedWorkspaces.list(),
    queryFn: listSharedWorkspaces,
    enabled,
    staleTime: 30_000,
    refetchOnWindowFocus: true,
  });
  return { ...query, enabled };
}

/** The shared entry for a workspace the caller reaches as a member; null for
 *  a personal workspace (and for every workspace with the feature off), and
 *  undefined while the list is read. */
export function useSharedEntry(workspaceId: string | null | undefined): SharedWorkspaceEntry | null | undefined {
  const { data, enabled, isLoading } = useSharedWorkspaces();
  if (!enabled || !workspaceId) return null;
  if (isLoading && !data) return undefined;
  return data?.workspaces.find((e) => e.workspace.workspace_id === workspaceId) ?? null;
}

/**
 * The ids of the caller's shared workspaces, for what must not take a shared
 * one for a personal one: undefined until the flags, the account and the list
 * are all read, where `useSharedWorkspaces` reads as off or empty. They stay so
 * once a read has given up, since what an earlier one brought may lack a
 * workspace joined since; `pending` is whether they may still come.
 */
export function useSharedWorkspaceIds(): { ids: ReadonlySet<string> | undefined; pending: boolean } {
  const flags = useFeatures();
  const flag = useFeatureEnabled('shared_workspaces');
  const { user, isError: userUnread } = useUser();
  const { unknown } = useAccount();
  const { data, enabled, isError } = useSharedWorkspaces();
  const failed = flags.isError || (flag && (userUnread || unknown || isError));
  const read = !failed && !!flags.data && (!flag || (!!user && (!enabled || !!data)));
  const entries = enabled ? data?.workspaces : undefined;
  const ids = useMemo(() => (read ? new Set(entries?.map((e) => e.workspace.workspace_id)) : undefined), [read, entries]);
  return { ids, pending: !read && !failed };
}

/** What the workspace offers its surfaces (`capabilitiesOf`). */
export function useWorkspaceCapabilities(workspaceId: string | null | undefined): WorkspaceCapabilities {
  return capabilitiesOf(useSharedEntry(workspaceId));
}

/** What a shared workspace's managers let leave it, as the caller's share
 *  and publish controls read it: null for a personal workspace (and with the
 *  feature off), so those controls stay as they always were. `rule` is the
 *  choice in force, null while the workspace is open to everyone. `people`
 *  counts who can open its links under "no one", once the list is read. */
export interface ShareOutState {
  rule: ShareOut | null;
  canShareOut: boolean;
  canChangeLinks: boolean;
  people: number | null;
}

export function useShareOut(workspaceId: string | null | undefined): ShareOutState | null {
  const entry = useSharedEntry(workspaceId);
  const shared = entry?.shared;
  const rule = shared && !shared.everyone ? shared.sharing : null;
  const { reach } = useWorkspaceAudience(entry, { people: rule === 'none', roster: rule === 'none' });
  if (!shared) return null;
  return { rule, canShareOut: shared.can_share_out, canChangeLinks: shared.can_change_links, people: reach };
}

/** The team a shared workspace names, as far as it is known. */
export interface AudienceTeam {
  id: string;
  /** Null until someone says it: the list names only the viewer's own teams,
   *  and the roster names it to anyone. A team is never shown by its id. */
  name: string | null;
  /** Everyone in it, inactive people included, once the roster is read. */
  people: TeamPerson[] | undefined;
  loading: boolean;
  failed: boolean;
}

/** Who can open a shared workspace: the teams it names and the people added
 *  to it individually. */
export interface WorkspaceAudience {
  teams: AudienceTeam[];
  /** The people added individually, inactive ones included, once read. */
  listed: SharedMember[] | undefined;
  /** Reaches it through any team. */
  inTeam: (userId: string) => boolean;
  /** Everyone who can open it, each once: its active listed people and its
   *  teams. Null until all are read. */
  reach: number | null;
}

/**
 * The workspace's audience, read only as far as a surface needs it: `people`
 * reads who is listed, and `roster` each selected team's people, or with
 * `'to name'` only when the list does not say the team's name, which the
 * roster gives anyone. The auth service keeps the roster, and nothing here
 * stores it.
 */
export function useWorkspaceAudience(
  entry: SharedWorkspaceEntry | null | undefined,
  { people, roster }: { people: boolean; roster: boolean | 'to name' },
): WorkspaceAudience {
  const workspaceId = entry?.workspace.workspace_id;
  const members = useWorkspaceMembers(workspaceId, people);
  const source = members.data ?? entry?.shared;
  const refs = source?.teams ?? (source?.team ? [source.team] : []);
  const reads = useQueries({
    queries: refs.map((ref) => ({
      queryKey: queryKeys.sharedWorkspaces.roster(workspaceId ?? '', ref.id),
      queryFn: () => getTeam(workspaceId!, ref.id),
      enabled: !!workspaceId && (roster === true || (roster === 'to name' && !ref.name)),
      staleTime: 30_000,
      retry: false,
    })),
  });
  const teams = refs.map((ref, i) => {
    const read = reads[i];
    const view = read.data?.id === ref.id ? read.data : undefined;
    return {
      id: ref.id, name: view?.name ?? ref.name ?? null, people: view?.people,
      loading: read.isLoading, failed: read.isError,
    };
  });
  const listed = members.data?.members;
  const throughTeams = new Set(teams.flatMap((team) =>
    team.people?.filter((p) => p.active).map((p) => p.user_id) ?? []));
  const reach = listed && teams.every((team) => team.people)
    ? new Set([...throughTeams, ...listed.filter((m) => m.active !== false).map((m) => m.user_id)]).size
    : null;
  return { teams, listed, inTeam: (id) => throughTeams.has(id), reach };
}

// A GET that started before a save can finish after the PUT. Apply the
// same revision ordering to both responses, even during a focus refresh.
function olderMembers(current: MembersView | undefined, incoming: MembersView) {
  return (current?.access_revision ?? 0) > (incoming.access_revision ?? 0);
}

export function useWorkspaceMembers(workspaceId: string | null | undefined, enabled = true) {
  return useQuery({
    queryKey: queryKeys.sharedWorkspaces.members(workspaceId ?? ''),
    queryFn: () => getMembers(workspaceId!),
    structuralSharing: (current, incoming) =>
      olderMembers(current as MembersView | undefined, incoming as MembersView)
        ? current : replaceEqualDeep(current, incoming),
    enabled: enabled && !!workspaceId,
    staleTime: 30_000,
    refetchOnWindowFocus: true,
  });
}

export function useCreateSharedWorkspace() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (body: SharedWorkspaceCreate) => createSharedWorkspace(body),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.list() }),
    onError: (err) => {
      if (sharedRefusal(err).kind === 'rule') rereadRules(queryClient);
    },
  });
}

export function useChangeMembers(workspaceId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (change: { edits: WorkspaceEdits } | { bots: BotSettings } | { leave: string } | { successor: string; revision: number }): Promise<MembersView | null | undefined> => {
      if ('edits' in change) return saveWorkspaceEdits(workspaceId, change.edits);
      if ('bots' in change) return saveBotSettings(workspaceId, change.bots);
      if ('successor' in change) await transferAndLeave(workspaceId, change.successor, change.revision);
      else await removeMember(workspaceId, change.leave);
      return null;
    },
    onError: (err) => {
      if (sharedRefusal(err).kind === 'rule') rereadRules(queryClient);
      if (['workspace_access_changed', 'last_manager', 'invalid_successor'].includes(String(apiErrorObject(err)?.type))) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.members(workspaceId) });
      }
    },
    onSuccess: (view, change) => {
      const key = queryKeys.sharedWorkspaces.members(workspaceId);
      if (view) {
        // The feed can deliver a later manager's save before this HTTP response.
        queryClient.setQueryData<MembersView>(key, (current) =>
          olderMembers(current, view) ? undefined : view);
      } else {
        void queryClient.invalidateQueries({ queryKey: key });
      }
      void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.list() });
      void queryClient.invalidateQueries({
        queryKey: queryKeys.sharedWorkspaces.team(workspaceId),
        refetchType: 'none',
      });
      // Who is in it, and whether members may bring bots, decide which bots
      // count here; the person's own bots list where theirs are.
      void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.bots(workspaceId) });
      const edits: Partial<WorkspaceEdits> = 'edits' in change ? change.edits : 'bots' in change ? change.bots : {};
      if (edits.member_bots !== undefined) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
      }
      // Who may make bots here, and the workspace's name, are on its bots' list.
      if (edits.bot_makers !== undefined || edits.name !== undefined) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      }
      // It decides whether this workspace's bots can be called in other
      // workspaces' chats, so their lists are read again too.
      if (edits.bot_outside_calls !== undefined) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.allBots() });
      }
      if (edits.name !== undefined || edits.description !== undefined) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.detail(workspaceId) });
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.lists() });
        void queryClient.invalidateQueries({ queryKey: queryKeys.threads.dispatchLivenessAll() });
      }
    },
  });
}
