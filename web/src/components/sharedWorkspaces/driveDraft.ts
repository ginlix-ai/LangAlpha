import type { DriveGrant, DriveGrantView } from '@/types/sharedWorkspaces';
import type { useWorkspaceDriveSpaces } from './useWorkspaceDriveSpaces';

type Files = ReturnType<typeof useWorkspaceDriveSpaces>['files'];
export type DriveDraft = Record<string, {
  writable: boolean | null;
  // Only a newly suggested team Drive disappears when that team is removed.
  origin: 'manual' | 'saved' | 'suggested';
  name?: string;
  teamId?: string;
}>;

export function forTeams(draft: DriveDraft, ids: string[]): DriveDraft {
  return Object.fromEntries(Object.entries(draft).filter(([, choice]) =>
    choice.origin !== 'suggested' || !choice.teamId || ids.includes(choice.teamId)));
}

export function changeDrive(
  draft: DriveDraft, id: string, mode: boolean | null, name: string, saved?: DriveGrantView, teamId?: string,
): DriveDraft {
  const next = { ...draft };
  if (saved && saved.writable === mode) delete next[id];
  else if (saved) next[id] = { origin: 'saved', writable: mode };
  else next[id] = {
    origin: draft[id]?.origin === 'manual' ? 'manual' : 'suggested',
    name, teamId, writable: mode,
  };
  return next;
}

// Losing a team on refresh is different from removing it in the picker.
export function needsDriveChoice(choice: DriveDraft[string] | undefined, ids: string[]) {
  return choice?.origin === 'suggested' && choice.writable !== null
    && !!choice.teamId && !ids.includes(choice.teamId);
}

export function createGrants(files: Files, ids: string[], draft: DriveDraft) {
  const available = new Set(files.map((space) => space.id));
  const grants: DriveGrant[] = [];
  for (const space of files) {
    const automatic = space.kind === 'org' || (space.team_id && ids.includes(space.team_id));
    const writable = draft[space.id] ? draft[space.id].writable : automatic ? true : null;
    if (writable !== null) grants.push({ space_id: space.id, writable });
  }
  // Refreshes can remove a Drive without the user having deselected it.
  let unavailable = Object.values(draft).some((choice) => needsDriveChoice(choice, ids));
  for (const [space_id, { writable }] of Object.entries(draft)) {
    if (writable === null || available.has(space_id)) continue;
    grants.push({ space_id, writable });
    unavailable = true;
  }
  return { grants, unavailable };
}

export function editGrants(draft: DriveDraft, saved: DriveGrantView[]) {
  const modes: Record<string, boolean | null> = {};
  for (const [id, choice] of Object.entries(draft)) {
    if (choice.writable !== null || choice.origin === 'saved') modes[id] = choice.writable;
  }
  const grants: DriveGrant[] = saved.filter((g) => !Object.hasOwn(modes, g.space_id));
  for (const [space_id, writable] of Object.entries(modes)) {
    if (writable !== null) grants.push({ space_id, writable });
  }
  return { modes, grants };
}
