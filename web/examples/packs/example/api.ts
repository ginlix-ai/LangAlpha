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

/** The reading list's query keys, so a removal refreshes every read of it. */
export const readingListKeys = {
  all: ['example', 'readingList'] as const,
  list: () => [...readingListKeys.all, 'list'] as const,
};

/** The user's reading list, newest first, in the server's order. */
export async function getReadingList(): Promise<ReadingItem[]> {
  const { data } = await api.get<{ items: ReadingItem[] }>('/api/v1/example/reading-list');
  return data.items;
}

/** Removes one item. A 404 means it is already gone, which is what was asked. */
export async function removeReadingItem(id: string): Promise<void> {
  try {
    await api.delete(`/api/v1/example/reading-list/${encodeURIComponent(id)}`);
  } catch (err) {
    if (apiErrorStatus(err) !== 404) throw err;
  }
}
