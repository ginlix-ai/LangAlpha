/**
 * One host's panel pointed at another workspace while it is up. A path names a
 * file in each, so nothing the panel holds by path follows it across.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  readWorkspaceFile: vi.fn(async (ws: string, path: string) => ({ content: `${path} in ${ws}`, mime: 'text/markdown', truncated: false, from: { kind: 'live' } })),
  readWorkspaceFileFull: vi.fn(),
  writeWorkspaceFile: vi.fn(),
  backupWorkspaceFiles: vi.fn(),
  getBackupStatus: vi.fn(async () => ({ backed_up: [], modified: [], files_backup: true })),
  deleteWorkspaceFiles: vi.fn(async (_ws: string, paths: string[]) => ({ deleted: paths, errors: [] })),
}));
vi.mock('@/pages/ChatAgent/utils/workspaceUpload', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  uploadToWorkspace: vi.fn(),
}));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: (id: string) => ({ data: { status: 'running', name: id, workspace_id: id } }) }));
const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', async (importOriginal) => ({ ...(await importOriginal<Record<string, unknown>>()), toast }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));
vi.mock('@/pages/ChatAgent/components/viewers/CodeEditor', () => ({
  default: ({ value, onChange }: { value?: string; onChange?: (v: string) => void }) => (
    <textarea data-testid="editor" value={value ?? ''} onChange={(e) => onChange?.(e.target.value)} />
  ),
}));

import { backupWorkspaceFiles, deleteWorkspaceFiles, readWorkspaceFileFull, writeWorkspaceFile } from '@/pages/ChatAgent/utils/api';
import { uploadToWorkspace } from '@/pages/ChatAgent/utils/workspaceUpload';
import FilePanel from '@/pages/ChatAgent/components/FilePanel';

const FILES: Record<string, string[]> = { home: ['report.md', 'docs/index.md'], ai: ['report.md', 'model.md'] };
const panel = (workspaceId: string, props: Partial<React.ComponentProps<typeof FilePanel>> = {}) => (
  <FilePanel workspaceId={workspaceId} threadId="t1" onClose={() => {}} files={FILES[workspaceId]} {...props} />
);

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
});

describe('FilePanel pointed at another workspace', () => {
  it('lets go of the files picked in the last one, so Delete cannot take their namesakes', async () => {
    const { rerender } = renderWithProviders(panel('home'));
    fireEvent.click(await screen.findByRole('button', { name: 'Select files' }));
    fireEvent.click(screen.getByText('report.md'));
    fireEvent.click(screen.getByRole('button', { name: 'Delete selected' }));
    expect(screen.getByText(/^Delete 1/)).toBeTruthy();

    rerender(panel('ai'));
    await screen.findByText('model.md');
    expect(screen.queryByText(/^Delete 1/)).toBeNull();
    expect(screen.getByRole('button', { name: 'Select files' })).toBeTruthy();
    expect(deleteWorkspaceFiles).not.toHaveBeenCalled();
  });

  it("lists all of it, not the last one's folder", async () => {
    const { rerender } = renderWithProviders(panel('home', { target: { kind: 'file', dir: 'docs', seq: 1 } }));
    expect(document.querySelector('.file-panel-tree-scope')?.textContent).toContain('docs/');
    rerender(panel('ai'));
    expect(await screen.findByText('model.md')).toBeTruthy();
    expect(document.querySelector('.file-panel-tree-scope')).toBeNull();
  });

  it("opens no editor on the last one's text, however late it arrives", async () => {
    let land: (read: Awaited<ReturnType<typeof readWorkspaceFileFull>>) => void = () => {};
    vi.mocked(readWorkspaceFileFull).mockImplementationOnce(() => new Promise((r) => { land = r; }));
    const { rerender } = renderWithProviders(panel('home', { target: { kind: 'file', path: 'report.md', seq: 1 } }));
    await screen.findByText('report.md in home');
    fireEvent.click(screen.getByTitle('Edit file'));

    rerender(panel('ai', { target: { kind: 'file', path: 'report.md', seq: 2 } }));
    await screen.findByText('report.md in ai');
    await act(async () => { land({ content: 'home text', version: null, rewriting: false, from: { kind: 'live' } }); });
    await act(async () => { await new Promise((r) => setTimeout(r, 20)); });
    expect(screen.queryByTestId('editor')).toBeNull();
  });

  it('keeps an upload to the last one, and says there why it failed', async () => {
    let fail: (e: unknown) => void = () => {};
    vi.mocked(uploadToWorkspace).mockImplementationOnce((_ws, _file, options) => {
      options?.onProgress?.({ phase: 'sending', percent: 42 });
      return new Promise((_, reject) => { fail = reject; });
    });
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const { rerender, container } = renderWithProviders(panel('home'));
    await screen.findByText('report.md');
    const drop = () => fireEvent.drop(container.querySelector('.file-panel-body')!, { dataTransfer: { files: [new File(['x'], 'a.bin')], types: ['Files'] } });
    const bar = () => container.querySelector<HTMLElement>('.file-panel-upload-progress-bar')?.style.width;
    drop();
    expect(bar()).toBe('42%');

    rerender(panel('ai'));
    await screen.findByText('model.md');
    expect(bar()).toBeUndefined();

    rerender(panel('home'));
    expect(bar()).toBe('42%');
    drop();
    expect(uploadToWorkspace).toHaveBeenCalledTimes(1);

    rerender(panel('ai'));
    await act(async () => { fail(new Error('the disk is full')); });
    expect(screen.queryByText('the disk is full')).toBeNull();
    rerender(panel('home'));
    expect(await screen.findByText('the disk is full')).toBeTruthy();
  });

  it('keeps what came of a delete and a backup it started there', async () => {
    let settle: (r: { deleted: string[]; errors: string[] }) => void = () => {};
    vi.mocked(deleteWorkspaceFiles).mockImplementationOnce(() => new Promise((r) => { settle = r as typeof settle; }));
    let backUp: (r: Awaited<ReturnType<typeof backupWorkspaceFiles>>) => void = () => {};
    vi.mocked(backupWorkspaceFiles).mockImplementationOnce(() => new Promise((r) => { backUp = r; }));
    const { rerender } = renderWithProviders(panel('home'));
    fireEvent.click(await screen.findByRole('button', { name: 'Backup files to database' }));
    fireEvent.click(screen.getByRole('button', { name: 'Select files' }));
    fireEvent.click(screen.getByText('report.md'));
    fireEvent.click(screen.getByRole('button', { name: 'Delete selected' }));
    fireEvent.click(screen.getByText(/^Delete 1/));

    rerender(panel('ai'));
    await screen.findByText('model.md');
    await act(async () => {
      settle({ deleted: [], errors: ['report.md'] });
      backUp({ synced: 1, skipped: 0, deleted: 0, errors: 0, unsaved_count: 1, unsaved: [{ path: 'huge.bin', reason: 'too_large' }] } as never);
    });
    expect(screen.queryByText('1 file(s) failed to delete')).toBeNull();
    expect(screen.queryByText(/huge\.bin/)).toBeNull();

    rerender(panel('home'));
    expect(await screen.findByText('1 file(s) failed to delete')).toBeTruthy();
    expect(screen.getByText(/huge\.bin/)).toBeTruthy();
  });

  it('closes the tab of a file whose delete finished while the panel was elsewhere', async () => {
    let settle: (r: { deleted: string[]; errors: string[] }) => void = () => {};
    vi.mocked(deleteWorkspaceFiles).mockImplementationOnce(() => new Promise((r) => { settle = r as typeof settle; }));
    const { rerender } = renderWithProviders(panel('home', { target: { kind: 'file', path: 'report.md', seq: 1 } }));
    await screen.findByText('report.md in home');
    fireEvent.click(await screen.findByRole('button', { name: 'Select files' }));
    fireEvent.click(document.querySelector('.file-panel-tree-col [title="report.md"]') ?? screen.getAllByText('report.md').at(-1)!);
    fireEvent.click(screen.getByRole('button', { name: 'Delete selected' }));
    fireEvent.click(screen.getByText(/^Delete 1/));

    rerender(panel('ai', { target: { kind: 'file', path: 'report.md', seq: 2 } }));
    await screen.findByText('report.md in ai');
    await act(async () => { settle({ deleted: ['report.md'], errors: [] }); });
    // A namesake here is another file.
    expect(screen.getByText('report.md in ai')).toBeTruthy();

    rerender(panel('home', { files: ['docs/index.md'] }));
    await screen.findByRole('button', { name: 'Select files' });
    await waitFor(() => expect(screen.queryByText('report.md')).toBeNull());
    expect(screen.queryByText('report.md in home')).toBeNull();
  });

  it('says a save failed that was still out when the panel left', async () => {
    vi.mocked(readWorkspaceFileFull).mockResolvedValueOnce({ content: 'home text', version: 'v1', rewriting: false, from: { kind: 'live' } });
    let fail: (e: unknown) => void = () => {};
    vi.mocked(writeWorkspaceFile).mockImplementationOnce(() => new Promise((_, reject) => { fail = reject; }));
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const { rerender } = renderWithProviders(panel('home', { target: { kind: 'file', path: 'report.md', seq: 1 } }));
    await screen.findByText('report.md in home');
    fireEvent.click(screen.getByTitle('Edit file'));
    fireEvent.change(await screen.findByTestId('editor'), { target: { value: 'home text, edited' } });
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 's', metaKey: true });
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }));
    await waitFor(() => expect(writeWorkspaceFile).toHaveBeenCalledTimes(1));

    rerender(panel('ai'));
    await screen.findByText('model.md');
    await act(async () => { fail(new Error('offline')); });
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.objectContaining({ description: "Couldn't save report.md" })));
  });
});
