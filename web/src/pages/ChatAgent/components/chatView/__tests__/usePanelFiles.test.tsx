import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook, act, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';
import { listWorkspaceFiles } from '@/pages/ChatAgent/utils/api';
import { usePanelFiles } from '../usePanelFiles';

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  listWorkspaceFiles: vi.fn(async (workspaceId: string) => ({ files: [`${workspaceId}.md`] })),
}));

// Home's panel may show another workspace's files, which the reader owns too.
// A turn writes in either, so the refresh after a write lists both, starting
// neither computer, and staling everything under Home's id would drop the file
// bodies its open tabs read.

const HOME = '11111111-1111-4111-8111-111111111111';
const SIBLING = '22222222-2222-4222-8222-222222222222';
const list = vi.mocked(listWorkspaceFiles);

let queryClient: QueryClient;

function render(props: Partial<Parameters<typeof usePanelFiles>[0]> = {}) {
  return renderHook(() => usePanelFiles({
    isHome: true,
    workspaceId: HOME,
    includeSystem: false,
    ...props,
  }), {
    wrapper: ({ children }) => <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>,
  }).result;
}

beforeEach(() => {
  queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  list.mockClear();
});

describe('usePanelFiles', () => {
  it("refreshes Home's files and the sibling's shown after a write, starting neither computer", async () => {
    const homeBody = queryKeys.workspaceFiles.body(HOME, 'notes.md', 'text');
    queryClient.setQueryData(homeBody, 'notes');
    const result = render();
    act(() => result.current.setOverride(SIBLING));
    await waitFor(() => expect(result.current.mentionFiles).toEqual([`${HOME}.md`]));
    expect(result.current.files).toEqual([`${SIBLING}.md`]);
    list.mockClear();

    await act(() => result.current.refreshAfterWrite());

    expect(list.mock.calls.map(([id]) => id).sort()).toEqual([HOME, SIBLING]);
    expect(list.mock.calls.every(([, , opts]) => opts?.autoStart === false)).toBe(true);
    expect(queryClient.getQueryState(homeBody)?.isInvalidated).toBe(false);
  });

  it("shows a sibling's files, with the way back to Home's", async () => {
    const result = render();
    expect(result.current.panelOrigin.onReturnHome).toBeNull();
    act(() => result.current.setOverride(SIBLING));
    expect(result.current.shownWorkspaceId).toBe(SIBLING);

    act(() => result.current.panelOrigin.onReturnHome?.());
    expect(result.current.shownWorkspaceId).toBe(HOME);
  });
});
