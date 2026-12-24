import { waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { listMemos } from '@/api/drive';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveMemo, DriveMemoQuery } from '@/types/drive';
import { useDriveMemos } from '../useDrive';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  listMemos: vi.fn(),
}));

const byRevised: DriveMemoQuery = { sort: 'revised', order: 'desc', status: null, ticker: null };
const memo = { entry_id: 'e1', path: 'aapl.md' } as unknown as DriveMemo;

beforeEach(() => {
  vi.resetAllMocks();
  // 'sp-a' answers at once; anything else stays pending, so only a placeholder could show.
  vi.mocked(listMemos).mockImplementation((space) =>
    space === 'sp-a' ? Promise.resolve({ memos: [memo], next: null }) : new Promise(() => {}));
});

describe('useDriveMemos: the last pages while the next are read', () => {
  it("shows none of another space's memos while the new space's are read", async () => {
    let space = 'sp-a';
    const { result, rerender } = renderHookWithProviders(() => useDriveMemos(space, byRevised));
    await waitFor(() => expect(result.current.data?.pages[0].memos).toEqual([memo]));
    space = 'sp-b';
    rerender();
    expect(result.current.data).toBeUndefined();
  });

  it('keeps the last pages up while the order changes within one space', async () => {
    let query = byRevised;
    vi.mocked(listMemos).mockImplementation((_space, q) =>
      q.order === 'desc' ? Promise.resolve({ memos: [memo], next: null }) : new Promise(() => {}));
    const { result, rerender } = renderHookWithProviders(() => useDriveMemos('sp-a', query));
    await waitFor(() => expect(result.current.data?.pages[0].memos).toEqual([memo]));
    query = { ...byRevised, order: 'asc' };
    rerender();
    expect(result.current.isPlaceholderData).toBe(true);
    expect(result.current.data?.pages[0].memos).toEqual([memo]);
  });
});
