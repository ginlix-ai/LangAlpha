import { api } from '@/api/client';
import type { LibraryItem, LibraryPage, PublishedLookup } from '@/types/orgLibrary';

const BASE = '/api/v1/org-library';

export async function getLibrary(cursor?: string | null, limit = 50): Promise<LibraryPage> {
  const params: Record<string, string | number> = { limit };
  if (cursor) params.cursor = cursor;
  const { data } = await api.get<LibraryPage>(BASE, { params });
  return data;
}

export async function getPublished(skillName: string): Promise<PublishedLookup> {
  const { data } = await api.get<PublishedLookup>(`${BASE}/published`, { params: { skill_name: skillName } });
  return data;
}

/** Publish, or publish again. With no title the server names the item as
 *  the app names the content, and an item published before keeps its own. */
export async function publishToLibrary(skillName: string, title?: string): Promise<LibraryItem> {
  const { data } = await api.post<LibraryItem>(BASE, {
    kind: 'skill',
    skill_name: skillName,
    ...(title ? { title } : {}),
  });
  return data;
}

/** Install a skill item into the viewer's account, or update the copy an
 *  earlier install made. */
export async function installFromLibrary(itemId: string): Promise<LibraryItem> {
  const { data } = await api.post<LibraryItem>(`${BASE}/${encodeURIComponent(itemId)}/install`);
  return data;
}

export async function removeFromLibrary(itemId: string): Promise<void> {
  await api.delete(`${BASE}/${encodeURIComponent(itemId)}`);
}
