import i18n from 'i18next';
import { vi } from 'vitest';
import type { DriveSpace } from '@/types/drive';
import type { DriveContextValue } from '../driveContext';
import { spaceInView, type SpaceInView } from '../driveSpaces';
import type { DriveActionsView } from '../useDriveActions';

const personal: DriveSpace = {
  id: 'sp-personal',
  kind: 'personal',
  name: null,
  folder: 'personal',
  created_at: '2026-11-01T00:00:00Z',
  usage: { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 },
  change_seq: 0,
  trash_days: 14,
  manager: true,
  purpose: 'files',
  can_publish: false,
  team_id: null,
};

/** The person's own space in view, their only one, addressed as `ref`. */
export function personalHere(ref = 'personal'): SpaceInView {
  return { ...spaceInView(i18n.t, [personal], null), ref };
}

/** A knowledge base in view, addressed as `ref`; a manager's, or not. */
export function knowledgeHere(ref = 'kb', manager = false): SpaceInView {
  const base: DriveSpace = { ...personal, id: ref, kind: 'team', name: 'Research', folder: 'kb-team-research', purpose: 'knowledge', manager, team_id: 't-1' };
  return spaceInView(i18n.t, [personal, base], ref);
}

/** The page's questions, each a mock. */
export function askStub(): DriveContextValue['ask'] {
  return { rename: vi.fn(), move: vi.fn(), copy: vi.fn(), newFolder: vi.fn(), memo: vi.fn(), share: vi.fn(), publish: vi.fn(), saveShared: vi.fn() };
}

/** A view for `useDriveActions` that does nothing, with no unsaved edit. */
export function actionsViewStub(): DriveActionsView {
  return { onMoved: vi.fn(), onLeft: vi.fn(), open: vi.fn(), unsaved: vi.fn(() => false) };
}
