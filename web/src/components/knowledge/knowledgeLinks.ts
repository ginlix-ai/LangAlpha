import { driveParams, type DriveLocation } from '@/lib/driveLinks';

export const KNOWLEDGE_ROUTE = '/knowledge';

/**
 * Addresses of the knowledge base page. `?space=` names a knowledge base by
 * its id (absent, the first listed: the organization's), and `?entry=` one
 * of its entries by its root id; inside an entry the place is written as the
 * Drive writes one (`file`, `dir`, `v`, `tab`), since the Drive's view shows it.
 */
export function knowledgeHref({ space, entry, at }: { space?: string | null; entry?: string | null; at?: DriveLocation } = {}): string {
  const out = new URLSearchParams();
  if (space) out.set('space', space);
  if (entry) {
    out.set('entry', entry);
    if (at) for (const [k, v] of driveParams({ ...at, space: null })) out.set(k, v);
  }
  const query = out.toString();
  return query ? `${KNOWLEDGE_ROUTE}?${query}` : KNOWLEDGE_ROUTE;
}

/** A Drive item's name as a title: a file's without its extension. */
export function titleFromName(name: string, kind: 'file' | 'folder'): string {
  if (kind === 'folder') return name;
  const dot = name.lastIndexOf('.');
  return dot > 0 ? name.slice(0, dot) : name;
}
