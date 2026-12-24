import { act, waitFor } from '@testing-library/react';
import { QueryClient, onlineManager, useQuery } from '@tanstack/react-query';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { clearHistory, copyEntry, getAttribution, getEntry, moveEntry, restoreTrash, saveFile, trashEntry } from '@/api/drive';
import { queryKeys } from '@/lib/queryKeys';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { useDriveAttribution, useDriveMutations, useSaveDriveFile } from '../useDrive';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getEntry: vi.fn(),
  moveEntry: vi.fn(),
  copyEntry: vi.fn(),
  trashEntry: vi.fn(),
  restoreTrash: vi.fn(),
  clearHistory: vi.fn(),
  getAttribution: vi.fn(),
  saveFile: vi.fn(),
}));

/** The open file's entry, observed as the page observes it, and the space's mutations. */
function openOn(path: string) {
  vi.mocked(getEntry).mockResolvedValue({ id: 'e1', path } as never);
  return renderHookWithProviders(() => ({
    entry: useQuery({ queryKey: queryKeys.drive.entry('personal', path), queryFn: () => getEntry('personal', path) }),
    m: useDriveMutations('personal'),
  }));
}

beforeEach(() => vi.resetAllMocks());

describe('useDriveMutations: the entry at a path that is no longer there', () => {
  it('is not read again after a move, which would only answer 404', async () => {
    const { result } = openOn('a/x.pdf');
    await waitFor(() => expect(result.current.entry.isSuccess).toBe(true));
    vi.mocked(moveEntry).mockResolvedValue({ id: 'e1', path: 'a/x.xlsx' } as never);
    await act(() => result.current.m.move.mutateAsync({ from: 'a/x.pdf', to: 'a/x.xlsx' }));
    await new Promise((r) => setTimeout(r, 0));
    expect(getEntry).toHaveBeenCalledTimes(1);
  });

  it('is not read again after it goes to the trash', async () => {
    const { result } = openOn('a/x.pdf');
    await waitFor(() => expect(result.current.entry.isSuccess).toBe(true));
    vi.mocked(trashEntry).mockResolvedValue('t1');
    await act(() => result.current.m.trash.mutateAsync('a/x.pdf'));
    await new Promise((r) => setTimeout(r, 0));
    expect(getEntry).toHaveBeenCalledTimes(1);
  });
});

describe("useDriveMutations: a clear and the entry's attribution", () => {
  it('reads who wrote what again, since the versions it named may be gone', async () => {
    vi.mocked(getAttribution).mockResolvedValue({ seq: 5, sha256: 'a', runs: [], versions: [] });
    const { result } = renderHookWithProviders(() => ({
      who: useDriveAttribution('personal', 'e1', { seq: 5, sha: 'a' }),
      m: useDriveMutations('personal'),
    }));
    await waitFor(() => expect(result.current.who.isSuccess).toBe(true));
    vi.mocked(clearHistory).mockResolvedValue({ dropped: 2, freed_bytes: 10 });
    await act(() => result.current.m.clear.mutateAsync({ entryId: 'e1', shown: { head: 5, final: null } }));
    await waitFor(() => expect(getAttribution).toHaveBeenCalledTimes(2));
  });

  it('keys it by the head seq too, so a restore to earlier bytes is read afresh', () => {
    expect(queryKeys.drive.attribution('personal', 'e1', 6, 'a')).not.toEqual(queryKeys.drive.attribution('personal', 'e1', 5, 'a'));
  });
});

describe('useDriveMutations: a file going to the trash or coming back', () => {
  it("reads the comment markers and every chat's queue again, so its comments leave them or return", async () => {
    const { result, queryClient } = openOn('a/x.md');
    await waitFor(() => expect(result.current.entry.isSuccess).toBe(true));
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    const read = () => invalidate.mock.calls.map(([f]) => f?.queryKey);

    vi.mocked(trashEntry).mockResolvedValue('t1');
    await act(() => result.current.m.trash.mutateAsync('a/x.md'));
    expect(read()).toContainEqual(queryKeys.drive.commentCountsAll);
    expect(read()).toContainEqual(queryKeys.artifacts.allQueued);

    invalidate.mockClear();
    vi.mocked(restoreTrash).mockResolvedValue([]);
    await act(() => result.current.m.restore.mutateAsync({ trashId: 't1' }));
    expect(read()).toContainEqual(queryKeys.drive.commentCountsAll);
    expect(read()).toContainEqual(queryKeys.artifacts.allQueued);
  });
});

describe('useDriveMutations: a request that settles after the space changed', () => {
  // Seeded data must outlive the test's few ticks with no observer on it.
  const keep = () => new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity }, mutations: { retry: false } } });

  /** The hook on 'sp-a', switched to 'sp-b' by a rerender, as the page does without remounting. */
  function onSpaceA<T>(hook: (space: string) => T) {
    const queryClient = keep();
    let space = 'sp-a';
    const view = renderHookWithProviders(() => hook(space), { queryClient });
    const toB = () => {
      space = 'sp-b';
      view.rerender();
    };
    return { ...view, toB };
  }

  it('invalidates the space the trash was made in, not the one in view when it lands', async () => {
    let land: (id: string) => void = () => {};
    vi.mocked(trashEntry).mockReturnValue(new Promise((r) => { land = r; }));
    const { result, queryClient, toB } = onSpaceA((space) => useDriveMutations(space));
    queryClient.setQueryData(queryKeys.drive.list('sp-a', ''), []);
    queryClient.setQueryData(queryKeys.drive.list('sp-b', ''), []);

    let done: Promise<unknown> = Promise.resolve();
    act(() => { done = result.current.trash.mutateAsync('a.md'); });
    toB();
    await act(async () => {
      land('t1');
      await done;
    });

    expect(queryClient.getQueryState(queryKeys.drive.list('sp-a', ''))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-b', ''))?.isInvalidated).toBe(false);
  });

  it('resets the cleared entry\'s attribution in the space the clear was made in', async () => {
    let land: (v: { dropped: number; freed_bytes: number }) => void = () => {};
    vi.mocked(clearHistory).mockReturnValue(new Promise((r) => { land = r; }));
    const { result, queryClient, toB } = onSpaceA((space) => useDriveMutations(space));
    const who = (space: string) => queryKeys.drive.attribution(space, 'e1', 5, 'a');
    queryClient.setQueryData(who('sp-a'), { seq: 5 });
    queryClient.setQueryData(who('sp-b'), { seq: 5 });

    let done: Promise<unknown> = Promise.resolve();
    act(() => { done = result.current.clear.mutateAsync({ entryId: 'e1', shown: { head: 5, final: null } }); });
    toB();
    await act(async () => {
      land({ dropped: 1, freed_bytes: 1 });
      await done;
    });

    expect(queryClient.getQueryData(who('sp-a'))).toBeUndefined();
    expect(queryClient.getQueryData(who('sp-b'))).toEqual({ seq: 5 });
  });

  it('invalidates both spaces of a move to another space as it was started, and not the one in view when it lands', async () => {
    let land: (e: DriveEntry) => void = () => {};
    vi.mocked(moveEntry).mockReturnValue(new Promise((r) => { land = r; }));
    const { result, queryClient, toB } = onSpaceA((space) => useDriveMutations(space));
    for (const space of ['sp-a', 'sp-b', 'sp-c']) queryClient.setQueryData(queryKeys.drive.list(space, ''), []);
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');

    let done: Promise<unknown> = Promise.resolve();
    act(() => { done = result.current.move.mutateAsync({ from: 'a.md', to: 'a.md', toSpace: 'sp-c' }); });
    toB();
    await act(async () => {
      land({ id: 'n1', path: 'a.md' } as DriveEntry);
      await done;
    });

    expect(moveEntry).toHaveBeenCalledWith('sp-a', 'a.md', 'a.md', { toSpace: 'sp-c' });
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-a', ''))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-c', ''))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-b', ''))?.isInvalidated).toBe(false);
    // The original went to the trash, and its comments with it.
    expect(invalidate.mock.calls.map(([f]) => f?.queryKey)).toContainEqual(queryKeys.drive.commentCountsAll);
  });

  it('sends a move within the space as the move it always was', async () => {
    vi.mocked(moveEntry).mockResolvedValue({ id: 'e1', path: 'b.md' } as DriveEntry);
    const { result } = onSpaceA((space) => useDriveMutations(space));
    await act(() => result.current.move.mutateAsync({ from: 'a.md', to: 'b.md', toSpace: 'sp-a' }));
    expect(moveEntry).toHaveBeenCalledWith('sp-a', 'a.md', 'b.md', { toSpace: undefined });
  });

  it('invalidates the space a copy landed in, as it was started', async () => {
    let land: (e: DriveEntry) => void = () => {};
    vi.mocked(copyEntry).mockReturnValue(new Promise((r) => { land = r; }));
    const { result, queryClient, toB } = onSpaceA((space) => useDriveMutations(space));
    for (const space of ['sp-b', 'sp-c']) queryClient.setQueryData(queryKeys.drive.list(space, ''), []);

    let done: Promise<unknown> = Promise.resolve();
    act(() => { done = result.current.copy.mutateAsync({ from: 'a.md', to: 'a.md', toSpace: 'sp-c', keepBoth: true }); });
    toB();
    await act(async () => {
      land({ id: 'n1', path: 'a.md' } as DriveEntry);
      await done;
    });

    expect(copyEntry).toHaveBeenCalledWith('sp-a', 'a.md', 'a.md', { toSpace: 'sp-c', keepBoth: true });
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-c', ''))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.drive.list('sp-b', ''))?.isInvalidated).toBe(false);
  });

  it('sends a trash started offline to the space it was made in once the network is back', async () => {
    vi.mocked(trashEntry).mockResolvedValue('t1');
    const { result, toB } = onSpaceA((space) => useDriveMutations(space));
    // Offline, the request waits and then runs as the hook's latest render
    // wrote it, which by then is for 'sp-b', where 'a.md' is another file.
    onlineManager.setOnline(false);
    try {
      let done: Promise<unknown> = Promise.resolve();
      act(() => { done = result.current.trash.mutateAsync('a.md'); });
      expect(trashEntry).not.toHaveBeenCalled();
      toB();
      await act(async () => {
        onlineManager.setOnline(true);
        await done;
      });
    } finally {
      onlineManager.setOnline(true);
    }

    expect(trashEntry).toHaveBeenCalledWith('sp-a', 'a.md');
    expect(trashEntry).not.toHaveBeenCalledWith('sp-b', expect.anything());
  });
});

describe('useSaveDriveFile: a save that lands after the space changed', () => {
  it('writes the saved entry into the space it was saved in and leaves the other as it was', async () => {
    let land: (e: DriveEntry) => void = () => {};
    vi.mocked(saveFile).mockReturnValue(new Promise((r) => { land = r; }));
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
    let space = 'sp-a';
    const { result, rerender } = renderHookWithProviders(() => useSaveDriveFile(space), { queryClient });
    const before = { id: 'b1', path: 'a.md', sha256: 'old' } as DriveEntry;
    queryClient.setQueryData(queryKeys.drive.entry('sp-b', 'a.md'), before);

    let done: Promise<unknown> = Promise.resolve();
    act(() => {
      done = result.current.mutateAsync({
        path: 'a.md',
        entry: { id: 'a1', sha256: 'old', name: 'a.md', is_text: true, size: 1 },
        text: 'new',
        ifMatch: 'old',
        sitting: 's1',
      });
    });
    space = 'sp-b';
    rerender();
    const saved = { id: 'a1', path: 'a.md', sha256: 'new' } as DriveEntry;
    await act(async () => {
      land(saved);
      await done;
    });

    expect(queryClient.getQueryData(queryKeys.drive.entry('sp-a', 'a.md'))).toEqual(saved);
    expect(queryClient.getQueryData(queryKeys.drive.entry('sp-b', 'a.md'))).toBe(before);
  });

  it('sends a save started offline to the space it was saved in once the network is back', async () => {
    vi.mocked(saveFile).mockResolvedValue({ id: 'a1', path: 'a.md', sha256: 'new' } as DriveEntry);
    let space = 'sp-a';
    const { result, rerender } = renderHookWithProviders(() => useSaveDriveFile(space));
    onlineManager.setOnline(false);
    try {
      let done: Promise<unknown> = Promise.resolve();
      act(() => {
        done = result.current.mutateAsync({
          path: 'a.md',
          entry: { id: 'a1', sha256: 'old', name: 'a.md', is_text: true, size: 1 },
          text: 'new',
          ifMatch: 'old',
          sitting: 's1',
        });
      });
      space = 'sp-b';
      rerender();
      await act(async () => {
        onlineManager.setOnline(true);
        await done;
      });
    } finally {
      onlineManager.setOnline(true);
    }

    expect(saveFile).toHaveBeenCalledTimes(1);
    expect(vi.mocked(saveFile).mock.calls[0][0]).toBe('sp-a');
  });
});
