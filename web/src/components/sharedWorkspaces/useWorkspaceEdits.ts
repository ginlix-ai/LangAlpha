import { useState } from 'react';
import { parseEmails, validAddress } from '@/lib/emailList';
import { editGrants, forTeams, type DriveDraft } from './driveDraft';
import type { MembersView, SharedRole, WorkspaceEdits } from '@/types/sharedWorkspaces';

function teamIds(view: MembersView) {
  return view.teams?.map((team) => team.id) ?? (view.team ? [view.team.id] : []);
}

function initial(view: MembersView): WorkspaceEdits {
  return {
    access_revision: view.access_revision ?? 0,
    everyone: view.everyone,
    team_ids: teamIds(view),
    roles: {},
    drive: {},
    add: [],
  };
}

function changed(view: MembersView, edits: WorkspaceEdits) {
  const saved = teamIds(view);
  const teamsChanged = saved.length !== edits.team_ids.length || saved.some((id) => !edits.team_ids.includes(id));
  return (edits.name !== undefined && edits.name !== view.name)
    || (edits.description !== undefined && edits.description !== (view.description ?? ''))
    || edits.everyone !== view.everyone
    || teamsChanged || edits.sharing !== undefined
    || edits.member_context !== undefined
    || edits.member_bots !== undefined
    || edits.bot_makers !== undefined
    || edits.bot_outside_calls !== undefined
    || edits.add.length > 0 || Object.keys(edits.roles).length > 0 || Object.keys(edits.drive).length > 0;
}

/** An older server does not say, and lets only a manager. */
export function maySetBots(you: MembersView['you']) {
  return you.can_set_bots ?? you.can_manage;
}

/** Pin the revision on the first edit. A background refresh must never silently
 * rebase a manager's draft onto someone else's changes. */
export function useWorkspaceEdits(current: MembersView | undefined, onEdit: () => void) {
  const [draft, setDraft] = useState<{ base: MembersView; edits: WorkspaceEdits } | null>(null);
  const [input, setInput] = useState('');
  const [drive, setDrive] = useState<DriveDraft>({});
  const view = draft?.base ?? current;
  const edits = draft?.edits ?? (view && initial(view));
  const stale = !!draft && (draft.base.access_revision !== current?.access_revision
    || draft.base.you.can_manage !== current?.you.can_manage
    || draft.base.you.can_set_bots !== current?.you.can_set_bots);

  // A search is transient. An address awaiting Enter belongs to the reviewed draft.
  const addresses = (text: string) => /[^\s,;@]@/.test(text) ? parseEmails(text.toLowerCase()) : [];
  const pending = addresses(input);
  const invalidEmail = !pending.every(validAddress);
  const stage = (patch: Partial<WorkspaceEdits>, text = input, choices = drive) => {
    if (!view || !edits || stale) return;
    onEdit();
    const next = { ...edits, ...patch };
    // Everyone temporarily hides teams. Only an explicit team removal
    // should discard its draft permission.
    const retained = forTeams(choices, next.team_ids);
    const visible = next.everyone ? forTeams(retained, []) : retained;
    next.drive = editGrants(visible, view.drive ?? []).modes;
    setDrive(retained);
    setInput(text);
    setDraft(addresses(text).length || changed(view, next) ? { base: view, edits: next } : null);
  };
  const role = (userId: string, value: SharedRole | null) => {
    const roles = { ...edits?.roles };
    if (view?.members.find((m) => m.user_id === userId)?.role === value) delete roles[userId];
    else roles[userId] = value;
    stage({ roles });
  };
  const reset = () => {
    setDraft(null);
    setDrive({});
    setInput('');
  };
  const { grants } = editGrants(edits?.everyone ? forTeams(drive, []) : drive, view?.drive ?? []);
  const submission = edits && {
    ...edits,
    name: edits.name?.trim() === view?.name ? undefined : edits.name?.trim(),
    description: edits.description === (view?.description ?? '') ? undefined : edits.description,
    team_ids: edits.everyone ? [] : edits.team_ids,
    sharing: edits.everyone ? undefined : edits.sharing,
    add: [...new Set([...edits.add, ...pending])],
  };
  const listed = new Set(view?.members.map((m) => m.email?.trim().toLowerCase()));
  const duplicates = submission?.add.filter((email) => listed.has(email)) ?? [];
  return {
    view, edits, submission, duplicates, hasDraft: !!draft, dirty: !!draft && !!submission && !!view && changed(view, submission),
    stale, grants, role, drive, stage, reset,
    input, invalidEmail, onDrive: (choices: DriveDraft) => stage({}, input, choices),
  };
}
