import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { QueryClient } from '@tanstack/react-query';
import { ApiError } from '@/api/client';
import { renderHookWithProviders } from '@/test/utils';

const api = vi.hoisted(() => ({
  getHomeWorkspace: vi.fn(),
  createPageGrant: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/workspaces', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  getHomeWorkspace: api.getHomeWorkspace,
}));
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  createPageGrant: api.createPageGrant,
}));

import { useHomeWorkspaceId } from '@/hooks/useHomeWorkspace';
import { useDriveFrame, type DrivePage } from '../useDriveComments';

afterEach(() => {
  api.getHomeWorkspace.mockReset();
  api.createPageGrant.mockReset();
});

const client = () => new QueryClient({ defaultOptions: { queries: { retry: false } } });
const page = (over: Partial<DrivePage> = {}): DrivePage => ({ entryId: 'e1', path: 'Q3/a b.html', sha: 'a', seq: 7, ...over });
const granted = (prefix = '/api/v1/drive-pages/g1/') => api.createPageGrant.mockResolvedValue({ prefix, expires_in: 43_200 });

describe('where a page in the Drive is framed', () => {
  it('is its own path under its grant, at the version its hash names', async () => {
    granted();
    const { result } = renderHookWithProviders(() => useDriveFrame('team-1', page(), 'view'), { queryClient: client() });
    expect(result.current.source).toBeNull();
    await waitFor(() => expect(result.current.source?.src).toBe('/api/v1/drive-pages/g1/Q3/a%20b.html?inject=view&drive_version=7'));
    expect(result.current.source?.sandbox).not.toContain('allow-same-origin');
    expect(api.createPageGrant).toHaveBeenCalledWith('team-1', 'e1');
    expect(api.getHomeWorkspace).not.toHaveBeenCalled();
  });

  it('opens at the section a link named', async () => {
    granted();
    const { result } = renderHookWithProviders(() => useDriveFrame('team-1', page({ section: 'Q3 é' }), 'view'), { queryClient: client() });
    await waitFor(() => expect(result.current.source?.src).toMatch(/drive_version=7#Q3%20%C3%A9$/));
  });

  it('is another document for other bytes or another place, under the grant it has', async () => {
    granted();
    let shown = page();
    const { result, rerender } = renderHookWithProviders(() => useDriveFrame('team-1', shown, 'view'), { queryClient: client() });
    await waitFor(() => expect(result.current.source).not.toBeNull());
    const seen = new Set([result.current.source!.key]);
    for (const next of [page({ sha: 'b', seq: 8 }), page({ path: 'Moved/a b.html' })]) {
      shown = next;
      rerender();
      seen.add(result.current.source!.key);
    }
    expect(seen.size).toBe(3);
    expect(api.createPageGrant).toHaveBeenCalledTimes(1);
  });

  it('says a grant that never came failed, and asks again', async () => {
    api.createPageGrant.mockRejectedValueOnce(new ApiError('refused', 'ERR_BAD_REQUEST', { data: null, status: 404, statusText: '', headers: {} }));
    const { result } = renderHookWithProviders(() => useDriveFrame('team-1', page(), 'view'), { queryClient: client() });
    await waitFor(() => expect(result.current.failed).toBe(true));
    granted();
    act(() => result.current.retry());
    await waitFor(() => expect(result.current.source).not.toBeNull());
    expect(result.current.failed).toBe(false);
  });
});

describe('a document that takes no bridge', () => {
  const lost = async (answers: () => Promise<unknown>) => {
    granted();
    vi.stubGlobal('fetch', vi.fn(answers));
    const onUnbridged = vi.fn();
    const { result } = renderHookWithProviders(() => useDriveFrame('team-1', page(), 'comments', onUnbridged), { queryClient: client() });
    await waitFor(() => expect(result.current.source).not.toBeNull());
    await act(async () => result.current.onUnbridged());
    return { result, onUnbridged };
  };
  afterEach(() => vi.unstubAllGlobals());

  it('is the page, where its address answers', async () => {
    const { result, onUnbridged } = await lost(async () => ({ ok: true }));
    expect(onUnbridged).toHaveBeenCalledOnce();
    expect(result.current.failed).toBe(false);
  });

  it.each([
    ['refuses', async () => ({ ok: false })],
    ['cannot be reached', async () => { throw new TypeError('offline'); }],
  ])('is a failure to retry, where it %s, and the retry loads it again', async (_what, answers) => {
    const { result, onUnbridged } = await lost(answers);
    expect(result.current.failed).toBe(true);
    expect(onUnbridged).not.toHaveBeenCalled();
    const was = result.current.source!.key;
    act(() => result.current.retry());
    await waitFor(() => expect(result.current.failed).toBe(false));
    expect(result.current.source!.key).not.toBe(was);
  });

  it('is loaded again under the new grant, never first under the old one, and stays a failure without one', async () => {
    const { result } = await lost(async () => ({ ok: false }));
    const was = result.current.source!.key;
    api.createPageGrant.mockRejectedValueOnce(new Error('down'));
    await act(async () => result.current.retry());
    expect(result.current).toMatchObject({ failed: true, source: { key: was } });
    granted('/api/v1/drive-pages/g2/');
    const framed: string[] = [];
    act(() => result.current.retry());
    await waitFor(() => {
      if (result.current.source!.key !== was) framed.push(result.current.source!.src);
      expect(framed.length).toBeGreaterThan(0);
    });
    expect(framed[0]).toContain('/drive-pages/g2/');
    expect(result.current.failed).toBe(false);
  });
});

describe('a page opened before Home is known', () => {
  it('is framed once, with the comment bridge, not first with the view bridge', async () => {
    granted();
    let home: (id: string) => void = () => {};
    api.getHomeWorkspace.mockImplementation(() => new Promise((resolve) => { home = (id) => resolve({ workspace_id: id }); }));
    const framed: (string | null)[] = [];
    // As the Drive asks: the comment bridge once Home's id is known, the view bridge until then.
    renderHookWithProviders(() => {
      const homeId = useHomeWorkspaceId();
      const { source } = useDriveFrame('personal', page(), homeId ? 'comments' : 'view');
      framed.push(source && new URL(source.src, 'http://x').searchParams.get('inject'));
    }, { queryClient: client() });
    await waitFor(() => expect(api.createPageGrant).toHaveBeenCalled());
    await act(async () => home('home-1'));
    await waitFor(() => expect(framed.at(-1)).toBe('comments'));
    expect(framed).not.toContain('view');
  });

  it('is framed with the view bridge once Home cannot be read', async () => {
    granted();
    api.getHomeWorkspace.mockRejectedValue(new Error('down'));
    const { result } = renderHookWithProviders(() => useDriveFrame('personal', page(), 'view'), { queryClient: client() });
    await waitFor(() => expect(result.current.source?.src).toContain('inject=view'));
  });
});
