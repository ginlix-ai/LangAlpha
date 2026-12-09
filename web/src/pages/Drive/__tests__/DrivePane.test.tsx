import { act, fireEvent, screen, within } from '@testing-library/react';
import { useLocation, useNavigate } from 'react-router';
import { describe, expect, it, vi } from 'vitest';
import { getChanges, getEntry, getSpaces, listEntries, listMemos, listVersions, moveEntry, trashEntry } from '@/api/drive';
import { driveHref, readDriveLocation, showsPane } from '@/lib/driveLinks';
import { renderWithProviders } from '@/test/utils';
import Drive from '../Drive';

vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/pages/ChatAgent/components/viewers/CodeEditor', () => ({ default: () => <div data-testid="editor" /> }));
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(),
  listEntries: vi.fn(),
  getChanges: vi.fn(),
  getEntry: vi.fn(),
  listMemos: vi.fn(),
  listVersions: vi.fn(),
  moveEntry: vi.fn(),
  trashEntry: vi.fn(),
}));

function Where() {
  const loc = useLocation();
  return <output data-testid="where">{loc.pathname + loc.search}</output>;
}

const usage = { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 };
const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true };
const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', usage: { ...usage, pool_bytes: null } };
const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research', usage: { ...usage, pool_bytes: 0 } };
const file = {
  id: 'e1', path: 'research/aapl.md', name: 'aapl.md', kind: 'file', size: 0, sha256: null, content_type: null, is_text: false,
  version: 1, created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, note: null, undo_until: null,
  memo: null,
};

function setup(route: string, beside?: React.ReactNode) {
  vi.mocked(getSpaces).mockResolvedValue([personal, team] as never);
  vi.mocked(listEntries).mockResolvedValue([]);
  vi.mocked(listMemos).mockResolvedValue({ memos: [], next: null });
  vi.mocked(getEntry).mockResolvedValue(file as never);
  vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
  vi.mocked(listVersions).mockResolvedValue({ versions: [], history_bytes: 0, too_large_for_history: false, clearable: 0 });
  renderWithProviders(<><Drive /><Where />{beside}</>, { route });
}
const where = () => screen.getByTestId('where');

describe('Drive page: a request that settles after the space changed', () => {
  const teamFile = '/drive?space=sp-team&file=research%2Faapl.md';
  function ToTeamFile() {
    const navigate = useNavigate();
    return <button type="button" onClick={() => navigate(teamFile)}>to the team's file</button>;
  }
  const open = async () => {
    setup('/drive?file=research%2Faapl.md', <ToTeamFile />);
    vi.mocked(listEntries).mockResolvedValue([file] as never);
    return within(await screen.findByTestId('drive-row-research/aapl.md')).getAllByRole('button')[0];
  };
  /** In the team's space, on its file of the same path, with the list read there. */
  const toTeam = async () => {
    // By its text: a rename's dialog hides the rest of the page from roles while it is open.
    fireEvent.click(screen.getByText("to the team's file"));
    await vi.waitFor(() => expect(listEntries).toHaveBeenCalledWith('sp-team', 'research'));
  };

  it("leaves another space's file of the same path open when a delete lands", async () => {
    let land!: (trashId: string) => void;
    vi.mocked(trashEntry).mockReturnValue(new Promise((resolve) => { land = resolve; }));
    fireEvent.keyDown(await open(), { key: 'Delete' });
    await vi.waitFor(() => expect(trashEntry).toHaveBeenCalledWith('personal', 'research/aapl.md'));
    await toTeam();
    await act(async () => land('t1'));
    expect(where()).toHaveTextContent(teamFile);
  });

  it("leaves another space's file of the same path where it is when a rename lands", async () => {
    let land!: (moved: typeof file) => void;
    vi.mocked(moveEntry).mockReturnValue(new Promise((resolve) => { land = resolve; }) as never);
    fireEvent.keyDown(await open(), { key: 'F2' });
    const name = await screen.findByDisplayValue('aapl.md');
    fireEvent.change(name, { target: { value: 'msft.md' } });
    fireEvent.keyDown(name, { key: 'Enter' });
    await vi.waitFor(() => expect(moveEntry).toHaveBeenCalledWith('personal', 'research/aapl.md', 'research/msft.md'));
    await toTeam();
    await act(async () => land({ ...file, path: 'research/msft.md', name: 'msft.md' }));
    expect(where()).toHaveTextContent(teamFile);
  });

  it('drops an open rename when another space comes into view, which would rename its file of the same path', async () => {
    fireEvent.keyDown(await open(), { key: 'F2' });
    await screen.findByDisplayValue('aapl.md');
    await toTeam();
    await vi.waitFor(() => expect(screen.queryByDisplayValue('aapl.md')).toBeNull());
    expect(moveEntry).not.toHaveBeenCalled();
  });
});

describe("Drive page: the file's pane beside the list", () => {
  it('keeps the list a column, the pane empty, when the space is switched beside an open file', async () => {
    setup('/drive?file=research%2Faapl.md');
    fireEvent.keyDown(await screen.findByTestId('drive-space-switcher'), { key: 'Enter' });
    fireEvent.click(await screen.findByRole('menuitemradio', { name: /Research/ }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive\?space=sp-team&pane=1$/));
    expect(await screen.findByText('Select a file to read it here.')).toBeInTheDocument();
  });

  it('keeps the open file when the list switches to the memos and back', async () => {
    setup('/drive?file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('button', { name: 'Memos' }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive\?memos=1&file=research%2Faapl\.md$/));
    fireEvent.click(await screen.findByRole('button', { name: 'Files' }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive\?file=research%2Faapl\.md$/));
  });

  it('keeps the pane through another folder, and gives the list its width back when it is closed', async () => {
    setup('/drive?dir=notes&pane=1');
    // The root crumb: another folder of the same space.
    fireEvent.click(await within(await screen.findByRole('navigation', { name: 'Folder path' })).findByRole('button', { name: 'Personal' }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive\?pane=1$/));
    fireEvent.click(screen.getByRole('button', { name: 'Close pane' }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive$/));
    expect(screen.queryByText('Select a file to read it here.')).toBeNull();
  });

  it("closes an open file from its header, to the file's folder alone", async () => {
    setup('/drive?file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('button', { name: 'Close file' }));
    await vi.waitFor(() => expect(where()).toHaveTextContent(/^\/drive\?dir=research$/));
  });

  it('shows the trash link under the memo list as under a folder', async () => {
    setup('/drive?memos=1');
    expect(await screen.findByRole('button', { name: 'Trash' })).toBeInTheDocument();
  });
});

describe('Drive addresses: the kept pane', () => {
  it('writes the pane only where no file fills it, and carries it through the trash', () => {
    expect(driveHref({ dir: 'a', pane: true })).toBe('/drive?dir=a&pane=1');
    expect(driveHref({ memos: true, pane: true })).toBe('/drive?memos=1&pane=1');
    expect(driveHref({ file: 'a/x.md', pane: true })).toBe('/drive?file=a%2Fx.md');
    expect(driveHref({ trash: true, pane: true })).toBe('/drive?trash=1&pane=1');
    expect(readDriveLocation(new URLSearchParams('dir=a&pane=1')).pane).toBe(true);
    expect(readDriveLocation(new URLSearchParams('dir=a')).pane).toBe(false);
  });

  it('lays a place out beside the pane for an open file or a kept pane, never in the trash or one pane at a time', () => {
    expect(showsPane({ file: 'x.md' }, false)).toBe(true);
    expect(showsPane({ dir: 'a', pane: true }, false)).toBe(true);
    expect(showsPane({ dir: 'a' }, false)).toBe(false);
    expect(showsPane({ trash: true, pane: true }, false)).toBe(false);
    expect(showsPane({ dir: 'a', pane: true }, true)).toBe(false);
    expect(showsPane({ file: 'x.md' }, true)).toBe(true);
  });
});
