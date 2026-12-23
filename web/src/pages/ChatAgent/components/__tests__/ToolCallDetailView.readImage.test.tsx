/**
 * An image Read's text says only that the image was attached, so its detail
 * shows the image: where a row has no Files tab to open (the market chat), the
 * detail is the only place its snapshot leads.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import ToolCallDetailView from '../ToolCallDetailView';
import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import type { ComputerFolders } from '../../utils/agentPaths';

const downloadWorkspaceFile = vi.fn();
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  downloadWorkspaceFile: (...args: unknown[]) => downloadWorkspaceFile(...args),
}));

const ROOT = '/Users/me/langalpha';
const SNAPSHOT = 'data:image/webp;base64,c25hcA==';
const TEXT = 'Loading image: x\n[Viewing image]';
const folders: ComputerFolders = { rootDir: ROOT, dirName: 'Home', siblings: [] };

function open(args: Record<string, unknown>, extra: Record<string, unknown> = {}) {
  return renderWithProviders(
    <WorkspaceProvider workspaceId="ws-1" downloadFile={null} folders={folders}>
      <ToolCallDetailView
        toolCallProcess={{
          toolName: 'Read', toolCall: { id: 'a', args }, isComplete: true,
          toolCallResult: { content: TEXT, artifact: { read_thumbnail: 'c25hcA==' } },
          ...extra,
        }}
      />
    </WorkspaceProvider>,
  );
}

describe('ToolCallDetailView, an image Read', () => {
  beforeEach(() => { downloadWorkspaceFile.mockReset(); });

  it('stands the snapshot in, then shows the file at full size, which opens larger', async () => {
    downloadWorkspaceFile.mockResolvedValue('blob:full');
    open({ file_path: `${ROOT}/Home/.agents/threads/t1/charts/fib 50%#1.png` });
    const image = screen.getByRole('img', { name: 'fib 50%#1.png' });
    expect(image).toHaveAttribute('src', SNAPSHOT);
    await waitFor(() => expect(image).toHaveAttribute('src', 'blob:full'));
    expect(downloadWorkspaceFile).toHaveBeenCalledWith('ws-1', '.agents/threads/t1/charts/fib 50%#1.png');
    expect(screen.queryByText(/Viewing image/)).toBeNull();

    // A button, so the keyboard opens it as the mouse does.
    fireEvent.click(screen.getByRole('button', { name: /fib 50%#1\.png/ }));
    expect(screen.getByRole('dialog', { name: 'fib 50%#1.png' })).toBeInTheDocument();
  });

  it('keeps the snapshot when the file is gone', async () => {
    downloadWorkspaceFile.mockRejectedValue(new Error('404'));
    open({ file_path: 'charts/gone.png' });
    await act(async () => { await Promise.resolve(); });
    expect(downloadWorkspaceFile).toHaveBeenCalled();
    expect(screen.getByRole('img', { name: 'gone.png' })).toHaveAttribute('src', SNAPSHOT);
  });

  // The page's cache is by path: it may hold the chart as it was before the Read.
  it('shows the snapshot, not an older cached copy, once the file is gone', async () => {
    downloadWorkspaceFile.mockResolvedValueOnce('blob:older');
    const first = open({ file_path: 'charts/redrawn.png' });
    await waitFor(() => expect(screen.getByRole('img')).toHaveAttribute('src', 'blob:older'));
    first.unmount();

    downloadWorkspaceFile.mockRejectedValueOnce(new Error('404'));
    const second = open({ file_path: 'charts/redrawn.png' });
    await waitFor(() => expect(screen.getByRole('img')).toHaveAttribute('src', SNAPSHOT));
    second.unmount();

    downloadWorkspaceFile.mockResolvedValueOnce('blob:newer');
    open({ file_path: 'charts/redrawn.png' });
    await waitFor(() => expect(screen.getByRole('img')).toHaveAttribute('src', 'blob:newer'));
  });

  it('never reads a namesake here for an image on another computer', () => {
    open({ file_path: 'charts/there.png', computer: 'Studio Mac' });
    expect(screen.getByRole('img', { name: 'there.png' })).toHaveAttribute('src', SNAPSHOT);
    expect(downloadWorkspaceFile).not.toHaveBeenCalled();
  });

  it('shows a web image, and the snapshot once its address no longer loads', () => {
    const url = 'https://example.com/chart.png?w=1';
    open({ file_path: url });
    const image = screen.getByRole('img');
    expect(image).toHaveAttribute('src', url);
    fireEvent.error(image);
    expect(image).toHaveAttribute('src', SNAPSHOT);
    // Neither draws: it rests there rather than going back to the address.
    fireEvent.error(image);
    expect(image).toHaveAttribute('src', SNAPSHOT);
  });

  it('keeps the text of a Read with no snapshot', () => {
    open({ file_path: 'notes.md' }, { toolCallResult: { content: 'plain notes' } });
    expect(screen.getByText('plain notes')).toBeInTheDocument();
    expect(screen.queryByRole('img')).toBeNull();
  });
});
