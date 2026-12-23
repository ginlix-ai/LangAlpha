import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { QueryClient, type UseQueryResult } from '@tanstack/react-query';
import { describe, expect, it, vi } from 'vitest';
import { ApiError } from '@/api/client';
import type { FileBody } from '@/pages/ChatAgent/components/filePanel/fileBody';
import type { ViewerCommentsTarget } from '@/pages/ChatAgent/components/viewers/comments/ViewerComments';
import { LIVE } from '@/pages/ChatAgent/utils/api/readFrom';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry, DriveVersions } from '@/types/drive';
import { DriveFilePane } from '../components/DriveFilePane';
import { DriveContext, type DriveContextValue } from '../driveContext';
import { askStub, personalHere } from './spaceFixture';
import type { DriveActions } from '../useDriveActions';
import type { DriveEditor } from '../useDriveEditor';

const api = vi.hoisted(() => ({ createPageGrant: vi.fn(), getEntry: vi.fn(), getHomeWorkspace: vi.fn() }));
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  createPageGrant: api.createPageGrant,
  getEntry: api.getEntry,
}));
vi.mock('@/pages/ChatAgent/utils/api/workspaces', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  getHomeWorkspace: api.getHomeWorkspace,
}));

vi.mock('@/pages/ChatAgent/components/viewers/comments/code/CodeFile', () => ({ CodeFile: () => <pre /> }));
const layer = vi.hoisted(() => ({ fileSha: undefined as string | null | undefined, shown: false }));
vi.mock('@/pages/ChatAgent/components/viewers/html/comments/lazyCommentLayer', () => ({
  LazyCommentLayer: Object.assign(
    (props: { fileSha?: string | null; view: { shown: boolean } }) => {
      layer.fileSha = props.fileSha;
      layer.shown = props.view.shown;
      return <div data-testid="comment-layer" />;
    },
    { preload: () => Promise.resolve() },
  ),
}));
// The head's comments, as the hook gives them: made against the entry's hash.
vi.mock('../useDriveFileComments', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../useDriveFileComments')>()),
  useDriveFileComments: ({ entry }: { entry: DriveEntry | undefined }) => ({
    target: entry
      ? ({
        workspaceId: 'home', kind: 'drive', path: entry.id, tabId: 'drive-file', active: true,
        ui: {} as ViewerCommentsTarget['ui'], fileSha: entry.sha256,
      } satisfies ViewerCommentsTarget)
      : null,
    tools: <span data-testid="comment-tools" />,
  }),
}));

const A = 'a'.repeat(64);
const B = 'b'.repeat(64);
const report = (sha: string, version: number): DriveEntry => ({
  id: 'e1', path: 'report.html', name: 'report.html', kind: 'file', size: 8, sha256: sha, content_type: 'text/html', is_text: true, version,
  created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, memo: null, undo_until: null,
});
const body = (content: string, sha: string) => ({
  data: { mode: 'text', mime: 'text/html', content, buffer: null, truncated: false, from: LIVE, version: sha } satisfies FileBody,
  isPending: false, isPlaceholderData: false, error: null, refetch: vi.fn(),
}) as unknown as UseQueryResult<FileBody>;

const viewing = { session: null, dirty: false, theirs: null, behind: false, editorRef: { current: null }, start: vi.fn() } as unknown as DriveEditor;
const noVersions = { data: undefined, isPending: false, error: null } as unknown as UseQueryResult<DriveVersions>;
const ctx = {
  here: personalHere(), actions: { pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(), trash: vi.fn(),
  leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
} as DriveContextValue;

const pane = (entry: DriveEntry, head: UseQueryResult<FileBody>) => (
  <DriveContext value={ctx}>
    <DriveFilePane
      path={entry.path} entry={entry} entryError={null} onRetry={vi.fn()}
      fileView={{ view: 'document', version: null, against: null }} versions={noVersions}
      mobile={false} editor={viewing} head={head} imageLoader={() => Promise.resolve('')} onOpenLink={vi.fn()}
    />
  </DriveContext>
);

const framed = () => [...document.querySelectorAll<HTMLIFrameElement>('iframe')].map((f) => new URL(f.src));
const opens = () => {
  api.getHomeWorkspace.mockResolvedValue({ workspace_id: 'home' });
  api.getEntry.mockImplementation(() => new Promise(() => {}));
  api.createPageGrant.mockResolvedValue({ prefix: '/api/v1/drive-pages/g1/', expires_in: 43_200 });
  return { queryClient: new QueryClient({ defaultOptions: { queries: { retry: false } } }) };
};
/** What the document in the last frame says to the app, as from its opaque origin. */
const fromPage = (data: unknown) => {
  const frame = [...document.querySelectorAll<HTMLIFrameElement>('iframe')].at(-1)!;
  act(() => { window.dispatchEvent(new MessageEvent('message', { data, origin: 'null', source: frame.contentWindow })); });
};

describe('an HTML file in the Drive', () => {
  it('is framed at its own address, and a save builds the new page over the one on screen', async () => {
    const { rerender } = renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), opens());
    await screen.findByTestId('comment-layer');
    expect(framed().map((u) => u.pathname + u.search)).toEqual(['/api/v1/drive-pages/g1/report.html?inject=comments&drive_version=1']);
    expect(layer.fileSha).toBe(A);
    fireEvent.load(document.querySelector('iframe')!);

    rerender(pane(report(B, 2), body('<p>b</p>', B)));
    await waitFor(() => expect(layer.fileSha).toBe(B));
    expect(framed().map((u) => u.searchParams.get('drive_version'))).toEqual(['1', '2']);
    // The layer waits for the page it is for to be the one on screen.
    expect(layer.shown).toBe(false);
  });

  it('is framed past what the Drive keeps as text, with no source to show', async () => {
    const large = { ...report(A, 1), is_text: false, size: 2 * 1024 * 1024 };
    renderWithProviders(pane(large, { data: undefined, isPending: true, error: null } as unknown as UseQueryResult<FileBody>), opens());
    await screen.findByTestId('comment-layer');
    expect(framed()).toHaveLength(1);
    expect(screen.queryByRole('button', { name: /source/i })).toBeNull();
  });

  it('opens the section a link in it names, as the heading spells it', async () => {
    renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), opens());
    await screen.findByTestId('comment-layer');
    fireEvent.load(document.querySelector('iframe')!);
    document.querySelector('iframe')!.focus();
    fromPage({ type: 'page:open-file', path: 'detail.html', fragment: '%E6%A6%82%E8%A7%88' });
    expect(ctx.go).toHaveBeenLastCalledWith({ file: 'detail.html', section: '概览' });
  });

  it('takes no comment on another file a link led the frame to', async () => {
    renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), opens());
    await screen.findByTestId('comment-layer');
    fromPage({ type: 'page:ready', path: 'report.html' });
    expect(screen.getByTestId('comment-layer')).toBeInTheDocument();
    fromPage({ type: 'page:ready', path: 'detail.html' });
    expect(screen.queryByTestId('comment-layer')).toBeNull();
  });

  it('offers comments again on its source once the frame was left on something that takes none', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true })));
    renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), opens());
    await screen.findByTestId('comment-layer');
    expect(screen.getByTestId('comment-tools')).toBeInTheDocument();
    fireEvent.load(document.querySelector('iframe')!);
    await waitFor(() => expect(screen.queryByTestId('comment-tools')).toBeNull(), { timeout: 4000 });
    fireEvent.click(screen.getByRole('button', { name: 'Source' }));
    expect(screen.getByTestId('comment-tools')).toBeInTheDocument();
    vi.unstubAllGlobals();
  });

  it('offers comments again once the page itself is back in the frame', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true })));
    renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), opens());
    await screen.findByTestId('comment-layer');
    fireEvent.load(document.querySelector('iframe')!);
    await waitFor(() => expect(screen.queryByTestId('comment-tools')).toBeNull(), { timeout: 4000 });
    fromPage({ type: 'page:ready', path: 'detail.html' });
    expect(screen.queryByTestId('comment-tools')).toBeNull();
    fromPage({ type: 'page:ready', path: 'report.html' });
    expect(screen.getByTestId('comment-tools')).toBeInTheDocument();
    vi.unstubAllGlobals();
  });

  it('shows why nothing is framed when its address could not be had, and asks again', async () => {
    const providers = opens();
    api.createPageGrant.mockRejectedValue(new ApiError('refused', 'ERR_BAD_REQUEST', { data: null, status: 404, statusText: '', headers: {} }));
    renderWithProviders(pane(report(A, 1), body('<p>a</p>', A)), providers);
    const again = await screen.findByRole('button', { name: /retry/i });
    expect(framed()).toEqual([]);
    api.createPageGrant.mockResolvedValue({ prefix: '/api/v1/drive-pages/g1/', expires_in: 43_200 });
    fireEvent.click(again);
    await waitFor(() => expect(framed()).toHaveLength(1));
  });
});
