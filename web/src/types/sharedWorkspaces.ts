/** Shared workspaces: one workspace several members of an organization each
 *  run their own turns in. Shapes as `/api/v1/shared-workspaces` and
 *  `/api/v1/workspaces/{id}/members` send them. */
import type { Workspace } from './api';

export const MAX_WORKSPACE_INVITATIONS = 50;

export type SharedRole = 'manager' | 'member';

/** Who may share a shared workspace's work outside it: managers only, any
 *  member, or no one (its links then open only for its people). Kept, and
 *  not applied, while the workspace is open to everyone. */
export type ShareOut = 'managers' | 'members' | 'none';

/** Who may make a bot in a shared workspace: anyone it reaches, or its
 *  managers alone. */
export type BotMakers = 'members' | 'managers';

/** A team a shared workspace may name, beside its listed people. */
export interface TeamRef {
  id: string;
  /** Known when the caller is in it; the team view gives it to anyone else. */
  name: string | null;
}

/** What the server tells the caller of a shared workspace beside its row. */
export interface SharedBlock {
  member_count?: number | null;
  avatars?: { user_id: string; name: string | null; email: string | null; avatar_url: string | null }[];
  role: SharedRole;
  /** A manager, or every member while no manager is active. */
  can_manage: boolean;
  /** Open to everyone in the organization, beside the listed people. */
  everyone: boolean;
  created_by: string | null;
  sharing: ShareOut;
  /** The caller may share its work with the organization and publish it. */
  can_share_out: boolean;
  /** The caller may turn a thread's or file's link on or off. */
  can_change_links: boolean;
  /** On the workspace's own list; false for someone in only through its team
   *  or everyone, who cannot leave it. Absent from an older server: listed. */
  listed?: boolean;
  teams?: TeamRef[];
  /** The first team, for compatibility with older servers. */
  team?: TeamRef | null;
  /** An admin of any selected team, who manages the workspace without being listed. */
  team_admin?: boolean;
  /** Members may bring their own bots into its chats. */
  member_bots: boolean;
  /** Who may make a bot here. Absent from an older server. */
  bot_makers?: BotMakers;
  /** Its bots answer calls from other workspaces' group chats. Absent from
   *  an older server, read as false. */
  bot_outside_calls?: boolean;
}

export interface SharedWorkspaceEntry {
  workspace: Workspace;
  shared: SharedBlock;
  /** In the caller's list: a thread there they have not read. */
  has_unread?: boolean;
}

export interface SharedWorkspaceList {
  workspaces: SharedWorkspaceEntry[];
  /** The `shared_workspaces.create` rule allows the caller to create one. */
  can_create: boolean;
}

export interface DriveGrant {
  space_id: string;
  writable: boolean;
}

export interface DriveGrantView extends DriveGrant {
  name: string;
  team_id: string | null;
  outside_team: boolean | null;
  grantor_has_access: boolean | null;
}

export interface SharedWorkspaceCreate {
  drive?: DriveGrant[];
  drive_confirmation?: string;
  name: string;
  description?: string;
  everyone: boolean;
  /** Email addresses of active members of the caller's organization. */
  members: string[];
  /** Teams the caller is in; never with `everyone`. */
  team_ids?: string[];
}

export interface SharedMember {
  user_id: string;
  name: string | null;
  email: string | null;
  avatar_url: string | null;
  role: SharedRole;
  /** False once their access through the organization ended (suspended or
   *  removed); null while their account cannot be read. */
  active: boolean | null;
  added_at: string;
}

/** Whether members' own answer preferences and personal memory reach the agent here. */
export interface MemberContextView {
  /** The caller's organization grants members' own context, and this deployment lets it. */
  organization: boolean;
  /** The workspace's managers have not turned it off here. */
  workspace: boolean;
  /** This deployment offers it, so a manager sees the switch whatever their own grant. */
  offered: boolean;
}

export interface WorkspaceEdits {
  name?: string;
  description?: string;
  access_revision: number;
  everyone: boolean;
  team_ids: string[];
  sharing?: ShareOut;
  member_context?: boolean;
  member_bots?: boolean;
  /** Managers and org admins only. */
  bot_makers?: BotMakers;
  /** Managers and org admins only. */
  bot_outside_calls?: boolean;
  add: string[];
  roles: Record<string, SharedRole | null>;
  drive: Record<string, boolean | null>;
  drive_confirmation?: string;
}

/** The settings an organization admin may change without managing the
 *  workspace, sent on their own. */
export type BotSettings = Pick<WorkspaceEdits, 'bot_makers' | 'bot_outside_calls'>;

export interface MembersView {
  name: string;
  description?: string | null;
  drive?: DriveGrantView[];
  workspace_id: string;
  everyone: boolean;
  sharing: ShareOut;
  member_context: MemberContextView;
  /** Members may bring their own bots into its chats. */
  member_bots: boolean;
  /** Who may make a bot here. Absent from an older server. */
  bot_makers?: BotMakers;
  /** As `SharedBlock.bot_outside_calls`. */
  bot_outside_calls?: boolean;
  members: SharedMember[];
  you: Pick<SharedBlock, 'role' | 'can_manage' | 'can_share_out' | 'can_change_links' | 'listed' | 'team_admin'> & {
    /** May set who makes bots and calls from other workspaces, which an
     *  organization admin may without managing it. Absent from an older
     *  server: a manager may. */
    can_set_bots?: boolean;
  };
  teams?: TeamRef[];
  team?: TeamRef | null;
  access_revision?: number;
}

export interface TeamPerson {
  user_id: string;
  name: string | null;
  email: string | null;
  avatar_url: string | null;
  /** Their role in the team: its admins manage the workspace. */
  role: 'admin' | 'member';
  /** An active member of the organization now. */
  active: boolean;
  /** Also added to the workspace individually, so leaving the team keeps them in. */
  listed: boolean;
}

/** The team a shared workspace names, as the auth service says now. */
export interface TeamView {
  id: string;
  name: string;
  people: TeamPerson[];
}

/** Who a shared workspace's thread or turn names. */
export interface ThreadSender {
  user_id: string;
  name: string | null;
}

/** On a thread of a shared workspace only. */
export interface SharedThreadInfo {
  created_by?: ThreadSender | null;
  last_sender?: ThreadSender | null;
  /** Shared with everyone in the workspace; false while its starter keeps it
   *  to themselves. */
  shared_with_workspace: boolean;
  /** Someone other than its starter has sent a turn there, so it can no
   *  longer be made private. */
  others_sent: boolean;
}
