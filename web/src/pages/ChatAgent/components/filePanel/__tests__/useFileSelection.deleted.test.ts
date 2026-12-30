import { describe, it, expect, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';

import { useFileSelection } from '../useFileSelection';
import { usePanelWork } from '../usePanelWork';

describe('the paths a delete took', () => {
  it('are let go of once each, one that lands while the others are being taken included', () => {
    const { result: work } = renderHook(() => usePanelWork());
    const took: string[][] = [];
    // A second delete settles in the same moment the first one's are taken.
    const onDeleted = vi.fn((paths: string[]) => {
      took.push(paths);
      if (took.length === 1) work.current.put('ws', (now) => ({ deletedPaths: [...now.deletedPaths, 'b.md'] }));
    });
    const { rerender } = renderHook(() => useFileSelection({
      workspaceId: 'ws', work: work.current, filteredSortedFiles: [], onDeleted,
      away: { describe: () => null } as unknown as Parameters<typeof useFileSelection>[0]['away'],
    }));

    act(() => work.current.put('ws', { deletedPaths: ['a.md'] }));
    act(() => rerender());
    act(() => rerender());

    expect(took).toEqual([['a.md'], ['b.md']]);
    expect(work.current.of('ws').deletedPaths).toEqual([]);
  });
});
