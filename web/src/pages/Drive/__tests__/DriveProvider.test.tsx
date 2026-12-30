import { act, fireEvent, screen, within } from '@testing-library/react';
import i18n from 'i18next';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { listEntries } from '@/api/drive';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry, DriveSpace } from '@/types/drive';
import { DriveProvider } from '../DriveProvider';
import { useDriveContext, type DriveContextValue } from '../driveContext';
import { spaceInView } from '../driveSpaces';
import type { NameResult } from '../useDriveActions';

const shareCode = vi.hoisted(() => ({ land: (_: boolean) => {} }));
vi.mock('../components/LazyDriveShareDialog', () => ({
  DriveShareDialog: Object.assign(
    ({ open, target }: { open: boolean; target: { name: string } }) => (open ? <div role="dialog">Share {target.name}</div> : null),
    { preload: () => new Promise<boolean>((r) => { shareCode.land = r; }) },
  ),
}));

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  listEntries: vi.fn(),
}));

type Value = Omit<DriveContextValue, 'ask'>;

const entry = { id: 'e1', name: 'a.md', path: 'a.md', kind: 'file' } as DriveEntry;

function Asker() {
  const { ask } = useDriveContext();
  return (
    <>
      <button type="button" onClick={() => ask.rename(entry)}>ask rename</button>
      <button type="button" onClick={() => ask.newFolder('')}>ask folder</button>
      <button type="button" onClick={() => ask.share(entry)}>ask share</button>
    </>
  );
}

describe('DriveProvider: a question dropped while its answer is still sending', () => {
  it('leaves the question asked in the next space open when that answer lands', async () => {
    let land: (r: NameResult) => void = () => {};
    const rename = vi.fn(() => new Promise<NameResult>((r) => { land = r; }));
    const value = (ref: string) => ({
      here: { ref, title: 'Drive', spaces: [], several: false, orgName: '', manages: false },
      actions: { rename, mkdir: vi.fn(), setMemo: vi.fn(), place: vi.fn() },
      host: 'page',
      fileCrumbs: false,
    }) as unknown as Value;
    const view = (ref: string) => <DriveProvider {...value(ref)}><Asker /></DriveProvider>;
    const { rerender } = renderWithProviders(view('sp-a'));

    fireEvent.click(screen.getByRole('button', { name: 'ask rename' }));
    const field = screen.getByRole('textbox');
    fireEvent.change(field, { target: { value: 'b.md' } });
    fireEvent.keyDown(field, { key: 'Enter' });
    expect(rename).toHaveBeenCalledWith(entry, 'b.md');

    // The space changes while the rename is sending, which drops its question,
    // and the person asks for a folder name in the new space.
    rerender(view('sp-b'));
    expect(screen.queryByRole('dialog')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'ask folder' }));
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    // The rename lands and its dialog closes the question it was opened for,
    // which is gone already; the folder name is another question.
    await act(async () => { land({ ok: true, path: 'b.md' }); });
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByRole('textbox')).toHaveValue('');
  });
});

describe('DriveProvider: Share while its code loads', () => {
  const press = (name: string) => fireEvent.click(screen.getByRole('button', { name }));
  beforeEach(() => {
    const value = {
      here: { ref: 'sp-a', title: 'Drive', spaces: [], several: false, orgName: '', manages: false },
      actions: { rename: vi.fn(), mkdir: vi.fn(), setMemo: vi.fn(), place: vi.fn() },
      host: 'page',
      fileCrumbs: false,
    } as unknown as Value;
    renderWithProviders(<DriveProvider {...value}><Asker /></DriveProvider>);
    press('ask share');
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('opens when it is there', async () => {
    await act(async () => shareCode.land(true));
    expect(screen.getByRole('dialog')).toHaveTextContent('Share a.md');
  });

  it('never takes the place of a question asked since', async () => {
    press('ask rename');
    await act(async () => shareCode.land(true));
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Share a.md');
    expect(screen.getByRole('textbox')).toHaveValue('a.md');
  });
});

describe('DriveProvider: where to move or copy an entry', () => {
  const usage = { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 };
  const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files' as const, can_publish: false, team_id: null, usage };
  const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal' } as DriveSpace;
  const org = { ...base, id: 'sp-org', kind: 'org', name: 'Acme', folder: 'org' } as DriveSpace;
  const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research' } as DriveSpace;
  const folder = (path: string) => ({ id: path, path, name: path.split('/').pop(), kind: 'folder' }) as DriveEntry;
  const notes = { id: 'e2', name: 'notes', path: 'notes', kind: 'folder' } as DriveEntry;
  const memo = { id: 'e3', name: 'aapl.md', path: 'notes/aapl.md', kind: 'file' } as DriveEntry;

  beforeEach(() => {
    vi.mocked(listEntries).mockImplementation(async (space) => (
      space === 'personal' ? [folder('notes'), folder('notes/old'), folder('work')] : [folder('shared')]
    ));
  });

  function Ask({ entry }: { entry: DriveEntry }) {
    const { ask } = useDriveContext();
    return (
      <>
        <button type="button" onClick={() => ask.move(entry)}>ask move</button>
        <button type="button" onClick={() => ask.copy(entry)}>ask copy</button>
      </>
    );
  }

  /** The provider on the personal space, among `spaces`, asked to move or copy `entry`. */
  function open(mode: 'move' | 'copy', entry: DriveEntry, spaces: DriveSpace[] = [personal, org, team]) {
    const place = vi.fn(async (): Promise<NameResult> => ({ ok: true, path: 'x' }));
    const value = {
      here: spaceInView(i18n.t, spaces, null),
      actions: { place, rename: vi.fn(), mkdir: vi.fn(), setMemo: vi.fn() },
      host: 'page',
      fileCrumbs: false,
    } as unknown as Value;
    renderWithProviders(<DriveProvider {...value}><Ask entry={entry} /></DriveProvider>);
    fireEvent.click(screen.getByRole('button', { name: `ask ${mode}` }));
    return { place, dialog: screen.getByRole('dialog') };
  }
  const chooseSpace = async (dialog: HTMLElement, name: RegExp) => {
    fireEvent.keyDown(within(dialog).getByTestId('drive-place-space'), { key: 'Enter' });
    fireEvent.click(await screen.findByRole('menuitemradio', { name }));
  };
  const submit = (dialog: HTMLElement, name: string) => fireEvent.click(within(dialog).getByRole('button', { name }));

  it('offers no space choice with the personal space alone, and the root is the Drive', async () => {
    const { dialog } = open('move', memo, [personal]);
    expect(within(dialog).queryByTestId('drive-place-space')).toBeNull();
    expect(await within(dialog).findByRole('option', { name: /notes/ })).toBeInTheDocument();
    expect(within(dialog).getByRole('option', { name: 'Drive' })).toBeInTheDocument();
    expect(within(dialog).queryByTestId('drive-place-access')).toBeNull();
  });

  it("lists the chosen space's folders from its root and moves into it with that space", async () => {
    const { dialog, place } = open('move', memo);
    await chooseSpace(dialog, /Research/);
    expect(await within(dialog).findByRole('option', { name: 'shared' })).toBeInTheDocument();
    expect(within(dialog).queryByRole('option', { name: /work/ })).toBeNull();
    expect(within(dialog).getByRole('option', { name: 'Research' })).toHaveAttribute('aria-selected', 'true');
    fireEvent.click(within(dialog).getByRole('option', { name: 'shared' }));
    submit(dialog, 'Move here');
    await vi.waitFor(() => expect(place).toHaveBeenCalledWith('move', memo, 'shared', team));
  });

  it('drops the folder picked in a space that left the list, so its path is not read in another', async () => {
    const place = vi.fn(async (): Promise<NameResult> => ({ ok: false }));
    const view = (spaces: DriveSpace[]) => {
      const value = {
        here: spaceInView(i18n.t, spaces, null),
        actions: { place, rename: vi.fn(), mkdir: vi.fn(), setMemo: vi.fn() },
        host: 'page',
        fileCrumbs: false,
      } as unknown as Value;
      return <DriveProvider {...value}><Ask entry={memo} /></DriveProvider>;
    };
    const { rerender } = renderWithProviders(view([personal, org, team]));
    fireEvent.click(screen.getByRole('button', { name: 'ask move' }));
    const dialog = screen.getByRole('dialog');
    await chooseSpace(dialog, /Research/);
    fireEvent.click(await within(dialog).findByRole('option', { name: 'shared' }));
    submit(dialog, 'Move here');
    await vi.waitFor(() => expect(place).toHaveBeenCalledWith('move', memo, 'shared', team));

    // Refused: the team is no longer the person's, and the list says so.
    rerender(view([personal, org]));
    expect(await within(dialog).findByRole('option', { name: /notes.*Current folder/ })).toHaveAttribute('aria-selected', 'true');
    expect(within(dialog).queryByRole('option', { name: 'shared' })).toBeNull();
    expect(within(dialog).getByRole('button', { name: 'Move here' })).toBeDisabled();
  });

  it("marks the current folder and keeps a move there off only in the entry's own space", async () => {
    const { dialog } = open('move', memo);
    expect(await within(dialog).findByRole('option', { name: /notes.*Current folder/ })).toHaveAttribute('aria-selected', 'true');
    expect(within(dialog).getByRole('button', { name: 'Move here' })).toBeDisabled();

    await chooseSpace(dialog, /Research/);
    await within(dialog).findByRole('option', { name: 'shared' });
    expect(within(dialog).queryByText('Current folder')).toBeNull();
    expect(within(dialog).getByRole('button', { name: 'Move here' })).toBeEnabled();
  });

  it("leaves a folder and its own folders out only in the folder's own space", async () => {
    vi.mocked(listEntries).mockImplementation(async (space) => (
      space === 'personal' ? [folder('notes'), folder('notes/old'), folder('work')] : [folder('notes'), folder('notes/old')]
    ));
    const { dialog } = open('move', notes);
    await within(dialog).findByRole('option', { name: /work/ });
    expect(within(dialog).queryByRole('option', { name: /notes/ })).toBeNull();
    expect(within(dialog).queryByRole('option', { name: 'old' })).toBeNull();

    await chooseSpace(dialog, /Research/);
    expect(await within(dialog).findByRole('option', { name: 'notes' })).toBeInTheDocument();
    expect(within(dialog).getByRole('option', { name: 'old' })).toBeInTheDocument();
  });

  it('copies into the folder the entry is in, where the copy lands beside it', async () => {
    const { dialog, place } = open('copy', memo);
    expect(within(dialog).getByRole('heading', { name: 'Copy aapl.md' })).toBeInTheDocument();
    await within(dialog).findByRole('option', { name: /notes.*Current folder/ });
    submit(dialog, 'Copy here');
    await vi.waitFor(() => expect(place).toHaveBeenCalledWith('copy', memo, 'notes', personal));
  });

  it('says who can open it in a team, the organization or the personal space, and for a move where the original goes', async () => {
    const access = (dialog: HTMLElement) => within(dialog).getByTestId('drive-place-access');
    const moving = open('move', memo).dialog;
    expect(within(moving).queryByTestId('drive-place-access')).toBeNull();
    await chooseSpace(moving, /Research/);
    expect(access(moving)).toHaveTextContent(
      'Everyone in Research can open and change it there. The original goes to the trash of Personal, with its earlier versions.',
    );
    await chooseSpace(moving, /Organization/);
    expect(access(moving)).toHaveTextContent(/^Everyone at Acme can open and change it there\. The original goes/);
  });

  it('says only the person can open a copy put in their own space, with nothing about an original', async () => {
    const value = {
      here: spaceInView(i18n.t, [personal, team], 'sp-team'),
      actions: { place: vi.fn(), rename: vi.fn(), mkdir: vi.fn(), setMemo: vi.fn() },
      host: 'page',
      fileCrumbs: false,
    } as unknown as Value;
    renderWithProviders(<DriveProvider {...value}><Ask entry={memo} /></DriveProvider>);
    fireEvent.click(screen.getByRole('button', { name: 'ask copy' }));
    const dialog = screen.getByRole('dialog');
    await chooseSpace(dialog, /Personal/);
    expect(within(dialog).getByTestId('drive-place-access')).toHaveTextContent(/^Only you can open it there\.$/);
  });
});
