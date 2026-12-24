import { api } from '@/api/client';
import { apiErrorStatus } from '@/api/errors';

/** One page on the reading list, as `GET /api/v1/example/reading-list` returns it. */
export interface ReadingItem {
  id: string;
  url: string;
  title: string;
  /** ISO 8601. */
  added_at: string;
}

/** The user's reading list, newest first, in the server's order. */
export async function getReadingList(): Promise<ReadingItem[]> {
  const { data } = await api.get<{ items: ReadingItem[] }>('/api/v1/example/reading-list');
  return data.items;
}

/**
 * Adds a page. A full list is refused with the pack's own code
 * (`example.list_full`), which base shows in the words `slots/refusals.ts` gives.
 */
export async function addReadingItem(body: { url: string; title?: string }): Promise<ReadingItem> {
  const { data } = await api.post<ReadingItem>('/api/v1/example/reading-list', body);
  return data;
}

/** Removes one item. A 404 means it is already gone, which is what was asked. */
export async function removeReadingItem(id: string): Promise<void> {
  try {
    await api.delete(`/api/v1/example/reading-list/${encodeURIComponent(id)}`);
  } catch (err) {
    if (apiErrorStatus(err) !== 404) throw err;
  }
}
