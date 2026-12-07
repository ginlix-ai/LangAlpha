/**
 * "Save to Drive…" in a workspace file's right-click menu: offered where the
 * reader has a Drive, the panel is theirs and the file can be downloaded, and
 * it acts on the row that was right-clicked, whatever else is selected.
 */
import type { ComponentProps } from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, fireEvent } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => {
  const orig = await importOriginal<Record<string, unknown>>();
  return {
    ...orig,
    readWorkspaceFile: vi.fn(async () => ({ content: '# Notes', mime: 'text/markdown', truncated: false, from: { kind: 'live' } })),
    readWorkspaceFileFull: vi.fn(async () => ({ content: '# Notes', version: null, rewriting: false, from: { kind: 'live' } })),
    writeWorkspaceFile: vi.fn(async () => ({ version: null })),
    downloadWorkspaceFileAsArrayBuffer: vi.fn(async () => ({ buffer: new ArrayBuffer(3), from: { kind: 'live' } })),
    triggerFileDownload: vi.fn(),
    resolveWorkspaceFile: vi.fn(),
  };
});
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));
vi.mock('@/pages/ChatAgent/components/SandboxSettingsPanel', () => ({ SandboxSettingsContent: () => null }));
let driveOn = true;
vi.mock('@/hooks/useFeatures', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useFeatures')>()),
  useFeatures: () => ({ data: [{ key: 'drive', enabled: driveOn }], isPending: false, isSuccess: true }),
}));
// The picker and the copy are the Drive's; here it shows what it was asked to copy.
const asked = vi.fn();
vi.mock('@/pages/Drive/SaveToDrive', () => ({
  default: (props: { name: string; read: () => Promise<ArrayBuffer> }) => {
    asked(props);
    return <div data-testid="save-to-drive">{props.name}</div>;
  },
}));

import * as api from '@/pages/ChatAgent/utils/api';
import FilePanel from '@/pages/ChatAgent/components/FilePanel';

const panel = (props: Partial<ComponentProps<typeof FilePanel>> = {}) => (
  <FilePanel workspaceId="ws" onClose={() => {}} files={['notes.md', 'q3.csv']} {...props} />
);

const SAVE = 'Save to Drive…';

function rightClick(path: string) {
  fireEvent.contextMenu(document.querySelector(`[data-row-path="${path}"]`)!);
}

beforeEach(() => {
  localStorage.clear();
  driveOn = true;
  asked.mockClear();
});

describe('Save to Drive in the file menu', () => {
  it('copies the right-clicked file, read as a download reads it', async () => {
    renderWithProviders(panel());
    rightClick('q3.csv');
    fireEvent.click(screen.getByRole('menuitem', { name: SAVE }));

    expect(await screen.findByTestId('save-to-drive')).toHaveTextContent('q3.csv');
    expect(screen.queryByRole('menu')).toBeNull();
    const ask = asked.mock.calls.at(-1)![0];
    expect((await ask.read()).byteLength).toBe(3);
    expect(api.downloadWorkspaceFileAsArrayBuffer).toHaveBeenCalledWith('ws', 'q3.csv');
  });

  it('copies from the workspace the file was chosen in, though the panel is given another', async () => {
    const { rerender } = renderWithProviders(panel());
    rightClick('q3.csv');
    fireEvent.click(screen.getByRole('menuitem', { name: SAVE }));
    await screen.findByTestId('save-to-drive');
    vi.mocked(api.downloadWorkspaceFileAsArrayBuffer).mockClear();

    rerender(panel({ workspaceId: 'other' }));
    await asked.mock.calls.at(-1)![0].read();
    expect(api.downloadWorkspaceFileAsArrayBuffer).toHaveBeenCalledWith('ws', 'q3.csv');
  });

  it('acts on the row right-clicked when several are selected', async () => {
    renderWithProviders(panel());
    fireEvent.click(document.querySelector('[data-row-path="notes.md"]')!, { metaKey: true });
    fireEvent.click(document.querySelector('[data-row-path="q3.csv"]')!, { metaKey: true });
    rightClick('q3.csv');
    expect(screen.getByRole('menuitem', { name: 'Download 2 files' })).toBeInTheDocument();
    fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' });
    rightClick('notes.md');
    fireEvent.click(screen.getByRole('menuitem', { name: SAVE }));

    expect(await screen.findByTestId('save-to-drive')).toHaveTextContent('notes.md');
  });

  it('is not offered without a Drive', () => {
    driveOn = false;
    renderWithProviders(panel());
    rightClick('notes.md');
    expect(screen.getByRole('menu')).toBeInTheDocument();
    expect(screen.queryByRole('menuitem', { name: SAVE })).toBeNull();
  });

  it('is not offered on a read-only panel', () => {
    renderWithProviders(panel({ readOnly: true }));
    rightClick('notes.md');
    expect(screen.queryByRole('menuitem', { name: SAVE })).toBeNull();
  });

  it('is not offered where the file cannot be downloaded', () => {
    renderWithProviders(panel({ canDownload: false }));
    rightClick('notes.md');
    expect(screen.queryByRole('menuitem', { name: SAVE })).toBeNull();
  });
});
