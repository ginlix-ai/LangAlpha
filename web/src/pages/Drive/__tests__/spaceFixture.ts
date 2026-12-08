import i18n from 'i18next';
import type { DriveSpace } from '@/types/drive';
import { spaceInView, type SpaceInView } from '../driveSpaces';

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
};

/** The person's own space in view, their only one, addressed as `ref`. */
export function personalHere(ref = 'personal'): SpaceInView {
  return { ...spaceInView(i18n.t, [personal], null), ref };
}
