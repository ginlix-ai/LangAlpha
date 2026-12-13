import { DRIVE_ROUTE, driveParams, type DriveLocation } from '@/lib/driveLinks';

/**
 * Addresses of a knowledge base, which the Drive page shows as one of its
 * spaces. `?space=` names the base by its id (absent, the Drive itself), and
 * `?entry=` one of its entries by its root id; inside an entry the place is
 * written as the Drive writes one (`file`, `dir`, `v`, `tab`), since the
 * Drive's view shows it.
 */
export function knowledgeHref({ space, entry, at }: { space?: string | null; entry?: string | null; at?: DriveLocation } = {}): string {
  if (!space) return DRIVE_ROUTE;
  const out = new URLSearchParams({ space });
  if (entry) {
    out.set('entry', entry);
    if (at) for (const [k, v] of driveParams({ ...at, space: null })) out.set(k, v);
  }
  return `${DRIVE_ROUTE}?${out.toString()}`;
}

/** A Drive item's name as a title: a file's without its extension. */
export function titleFromName(name: string, kind: 'file' | 'folder'): string {
  if (kind === 'folder') return name;
  const dot = name.lastIndexOf('.');
  return dot > 0 ? name.slice(0, dot) : name;
}
