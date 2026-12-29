import { QueryClient } from '@tanstack/react-query';
import { act, fireEvent, screen, within } from '@testing-library/react';
import { useLocation, useNavigate } from 'react-router';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { getChanges, getEntry, getSpaces, listEntries, listMemos, listTrash, listVersions, purgeTrash, restoreTrash } from '@/api/drive';
import { toast } from '@/components/ui/use-toast';
import { runAuthResets } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { keepDraft } from '../driveDrafts';
import { renderWithProviders } from '@/test/utils';
import Drive from '../Drive';

vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => true }));
vi.mock('@/pages/ChatAgent/components/viewers/CodeEditor', () => ({ default: () => <div data-testid="editor" /> }));
// Kept drafts live in memory by entry id: one test's draft is no other's.
afterEach(() => runAuthResets());
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(),
  listEntries: vi.fn(),
  getChanges: vi.fn(),
  getEntry: vi.fn(),
  listMemos: vi.fn(),
  listVersions: vi.fn(),
  listTrash: vi.fn(),
  purgeTrash: vi.fn(),
  restoreTrash: vi.fn(),
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

function Where() {
  const loc = useLocation();
  return <output data-testid="where">{loc.pathname + loc.search}</output>;
}

describe('Drive page on a phone', () => {
  it('shows the spaces failing to load, with its retry, when opened on a file link', async () => {
    vi.mocked(getSpaces).mockRejectedValue(new Error('Network Error'));
    const { container } = renderWithProviders(<Drive />, { route: '/drive?file=notes%2Fq3.md' });
    expect(await screen.findByText('Could not load this. Check your connection and try again.')).toBeInTheDocument();
    // Not the file layout, which hides the folder side on a phone.
    expect(container.querySelector('.drive-shell.has-file')).toBeNull();
  });
});

describe('Drive page: the space its address names', () => {
  it('goes to the personal space instead of loading for ever', async () => {
    vi.mocked(getSpaces).mockResolvedValue([{
      id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', manager: true, created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14,
      usage: { bytes: 0, entries: 0, max_bytes: 1, pool_bytes: null, max_entries: 1, max_file_bytes: 1 },
    }] as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=sp-gone&dir=a&file=a%2Fx.md' });
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive$/));
  });

  it('writes the personal space named by its kind as the address leaves it out, keeping the place', async () => {
    vi.mocked(getSpaces).mockResolvedValue([{
      id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', manager: true, created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14,
      usage: { bytes: 0, entries: 0, max_bytes: 1, pool_bytes: null, max_entries: 1, max_file_bytes: 1 },
    }] as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=personal&dir=Memos' });
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?dir=Memos$/));
  });
});

describe('Drive page: back from an open file, on a phone', () => {
  const space = {
    id: 'sp-personal', kind: 'personal', created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14,
    usage: { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 },
  };
  const file = {
    id: 'e1', path: 'research/aapl.md', name: 'aapl.md', kind: 'file', size: 0, sha256: null, content_type: null, is_text: false,
    version: 1, created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, note: null, undo_until: null,
    memo: { marked: true, status: 'draft', tickers: [], final_seq: null, final_at: null },
  };
  const version = (seq: number) => ({
    seq, size: 0, sha256: String(seq).repeat(64), created_at: '2026-11-01T00:00:00Z', note: null, change_id: null, restored_from: null,
    is_text: true, expires_at: null, text: 'text' as const,
    actor: { kind: 'person' as const, user_id: 'u', agent: null, via: 'app', thread_id: null, thread_title: null, run_id: null, workspace_id: null },
  });
  const setup = (route: string, beside?: React.ReactNode) => {
    vi.mocked(getSpaces).mockResolvedValue([space] as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(listMemos).mockResolvedValue({ memos: [], next: null });
    vi.mocked(getEntry).mockResolvedValue(file as never);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
    vi.mocked(listVersions).mockResolvedValue({ versions: [3, 2, 1].map(version), history_bytes: 0, too_large_for_history: false, clearable: 2 });
    renderWithProviders(<><Drive /><Where />{beside}</>, { route });
  };

  it('returns to the memo list a file was opened from', async () => {
    setup('/drive?memos=1&file=research%2Faapl.md&tab=record');
    fireEvent.click(await screen.findByRole('button', { name: 'Back to memos' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?memos=1$/);
  });

  it('returns to that list as it was narrowed and sorted', async () => {
    setup('/drive?memos=1&status=final&ticker=AAPL&sort=name&order=asc&file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('button', { name: 'Back to memos' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?memos=1&status=final&ticker=AAPL&sort=name&order=asc$/);
    await vi.waitFor(() => expect(listMemos).toHaveBeenLastCalledWith('personal', { status: 'final', ticker: 'AAPL', sort: 'name', order: 'asc' }, null));
  });

  it('keeps what narrows the memo list in the address, and reads no value it does not know', async () => {
    setup('/drive?memos=1&status=lost&sort=size');
    await vi.waitFor(() => expect(listMemos).toHaveBeenLastCalledWith('personal', { status: null, ticker: null, sort: 'revised', order: 'desc' }, null));
    fireEvent.click(await screen.findByRole('button', { name: 'Final' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?memos=1&status=final$/);
    fireEvent.click(screen.getByRole('button', { name: 'All' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?memos=1$/);
  });

  it('returns to the folder a file was opened from', async () => {
    setup('/drive?file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('button', { name: 'Back to folder' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?dir=research$/);
  });

  it('keeps the memo list in the address while the file moves between its views', async () => {
    setup('/drive?memos=1&file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('tab', { name: 'Record' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/drive?memos=1&file=research%2Faapl.md&tab=record');
  });

  it('writes the address as the file reads it: an old history link as the record, the head as no version', async () => {
    setup('/drive?file=research%2Faapl.md&history=1&v=1');
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?file=research%2Faapl\.md&tab=record$/));
  });

  it('writes an old history link as the record even when nothing else in it differs', async () => {
    setup('/drive?file=research%2Faapl.md&history=1');
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?file=research%2Faapl\.md&tab=record$/));
  });

  it('drops a comparison with a version no longer kept from the address', async () => {
    vi.mocked(getEntry).mockResolvedValue({ ...file, version: 3 } as never);
    setup('/drive?file=research%2Faapl.md&tab=changes&v=2&vs=9');
    vi.mocked(getEntry).mockResolvedValue({ ...file, version: 3 } as never);
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?file=research%2Faapl\.md&tab=changes&v=2$/));
  });

  it('keeps a comparison with a version saved since the versions were last read, until they are read again', async () => {
    vi.mocked(getSpaces).mockResolvedValue([space] as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(listMemos).mockResolvedValue({ memos: [], next: null });
    vi.mocked(getEntry).mockResolvedValue({ ...file, version: 3 } as never);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
    const answer = (seqs: number[]) => ({ versions: seqs.map(version), history_bytes: 0, too_large_for_history: false, clearable: 1 });
    let arrive!: (value: ReturnType<typeof answer>) => void;
    vi.mocked(listVersions).mockReturnValue(new Promise((resolve) => { arrive = resolve; }) as never);
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    queryClient.setQueryData(queryKeys.drive.versions('personal', file.id), answer([2, 1]), { updatedAt: 1 });
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?file=research%2Faapl.md&tab=changes&v=2&vs=3', queryClient });
    expect(await screen.findByRole('tab', { name: 'Changes' })).toHaveAttribute('aria-selected', 'true');
    await vi.waitFor(() => expect(listVersions).toHaveBeenCalled());
    expect(screen.getByTestId('where')).toHaveTextContent('tab=changes&v=2&vs=3');
    await act(async () => { arrive(answer([3, 2, 1])); });
    expect(screen.getByTestId('where')).toHaveTextContent('tab=changes&v=2&vs=3');
  });

  it('keeps that comparison when reading the versions again fails', async () => {
    vi.mocked(getSpaces).mockResolvedValue([space] as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(listMemos).mockResolvedValue({ memos: [], next: null });
    vi.mocked(getEntry).mockResolvedValue({ ...file, version: 3 } as never);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
    let fail!: (reason: Error) => void;
    vi.mocked(listVersions).mockReturnValue(new Promise((_, reject) => { fail = reject; }) as never);
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const stale = { versions: [2, 1].map(version), history_bytes: 0, too_large_for_history: false, clearable: 1 };
    queryClient.setQueryData(queryKeys.drive.versions('personal', file.id), stale, { updatedAt: 1 });
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?file=research%2Faapl.md&tab=changes&v=2&vs=3', queryClient });
    expect(await screen.findByRole('tab', { name: 'Changes' })).toHaveAttribute('aria-selected', 'true');
    await vi.waitFor(() => expect(listVersions).toHaveBeenCalled());
    await act(async () => { fail(new Error('Network Error')); });
    await vi.waitFor(() => expect(queryClient.getQueryState(queryKeys.drive.versions('personal', file.id))?.status).toBe('error'));
    expect(screen.getByTestId('where')).toHaveTextContent('tab=changes&v=2&vs=3');
  });

  it("keeps a memo's other view over its kept draft, and opens the draft at the document", async () => {
    keepDraft(file.id, { base: { sha: 'a'.repeat(64), content: 'base' }, draft: 'mine', note: '', sitting: 's' });
    setup('/drive?file=research%2Faapl.md&tab=changes');
    expect(await screen.findByRole('tab', { name: 'Changes' })).toHaveAttribute('aria-selected', 'true');
    expect(screen.queryByRole('button', { name: 'Save' })).toBeNull();
    expect(screen.getByTestId('where')).toHaveTextContent('tab=changes');
    fireEvent.click(screen.getByRole('tab', { name: 'Document' }));
    expect(await screen.findByRole('button', { name: 'Save' })).toBeInTheDocument();
    expect(await screen.findByTestId('editor')).toBeInTheDocument();
  });

  it('drops the question about unsaved changes once another file comes into view, which has none of them', async () => {
    keepDraft(file.id, { base: { sha: 'a'.repeat(64), content: 'base' }, draft: 'mine', note: '', sitting: 's' });
    function ToOtherFile() {
      const navigate = useNavigate();
      return <button type="button" onClick={() => navigate('/drive?file=notes%2Fq3.md')}>to another file</button>;
    }
    setup('/drive?file=research%2Faapl.md', <ToOtherFile />);
    await screen.findByRole('button', { name: 'Save' });
    fireEvent.click(screen.getByRole('button', { name: 'Back to folder' }));
    expect(await screen.findByText('Discard your unsaved changes?')).toBeInTheDocument();
    // Back, a link: a way there that asks nothing, as the editor's draft is kept.
    fireEvent.click(screen.getByText('to another file'));
    await vi.waitFor(() => expect(screen.queryByText('Discard your unsaved changes?')).toBeNull());
  });

  it('drops a version and a tab from the address of a plain file', async () => {
    vi.mocked(getEntry).mockResolvedValue({ ...file, memo: null } as never);
    setup('/drive?file=research%2Faapl.md&tab=changes&v=3&vs=1');
    vi.mocked(getEntry).mockResolvedValue({ ...file, memo: null } as never);
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?file=research%2Faapl\.md$/));
  });
});

describe('Drive page: spaces', () => {
  const usage = { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 };
  const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files' as const, can_publish: false, team_id: null };
  const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', usage: { ...usage, pool_bytes: null } };
  const org = { ...base, id: 'sp-org', kind: 'org', name: 'Acme', folder: 'org', usage: { ...usage, pool_bytes: 0 } };
  const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research', usage: { ...usage, pool_bytes: 0 } };
  const notFound = () => Object.assign(new Error('Request failed with status code 404'), { response: { status: 404, data: {}, headers: {} } });

  const stub = (spaces: unknown[]) => {
    vi.mocked(getSpaces).mockResolvedValue(spaces as never);
    vi.mocked(listEntries).mockResolvedValue([]);
    vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
  };

  it('keeps the title and no menu with the personal space alone', async () => {
    stub([personal]);
    renderWithProviders(<Drive />, { route: '/drive' });
    expect(await screen.findByRole('heading', { name: 'Drive' })).toBeInTheDocument();
    expect(screen.queryByTestId('drive-space-switcher')).toBeNull();
  });

  it('names the space in view and switches to another at its root', async () => {
    stub([personal, org, team]);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?dir=notes' });
    const trigger = await screen.findByTestId('drive-space-switcher');
    expect(trigger).toHaveTextContent('Personal');
    // A title's height is under a finger's, so the trigger takes the touch hit area.
    expect(trigger).toHaveClass('tap-target');
    // The root crumb names the space too.
    expect(within(screen.getByRole('navigation', { name: 'Folder path' })).getByRole('button', { name: 'Personal' })).toBeInTheDocument();
    fireEvent.keyDown(trigger, { key: 'Enter' });
    expect(await screen.findByRole('menuitemradio', { name: /Personal/ })).toHaveAttribute('aria-checked', 'true');
    expect(screen.getByRole('menuitemradio', { name: /Organization/ })).toHaveTextContent('Everyone at Acme');
    expect(screen.getByText('Acme')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('menuitemradio', { name: /Research/ }));
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-team$/));
  });

  it('opens a space an agent link names by its folder, writing the address by its id', async () => {
    stub([personal, org, team]);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=team-research&dir=a' });
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-team&dir=a$/));
    expect(await screen.findByTestId('drive-space-switcher')).toHaveTextContent('Research');
  });

  /** Opens the team's space, listed when the page opened, as one the person was taken off before its first read. */
  const takenOffTeam = () => {
    vi.mocked(toast).mockClear();
    stub([personal, org]);
    vi.mocked(getSpaces).mockResolvedValueOnce([personal, org, team] as never);
    vi.mocked(listEntries).mockImplementation(async (space) => {
      if (space === 'sp-team') throw notFound();
      return [];
    });
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=sp-team' });
  };

  it('goes back to the personal space once a shared one answers 404 and is no longer listed', async () => {
    takenOffTeam();
    await vi.waitFor(() => expect(listEntries).toHaveBeenCalledWith('sp-team', ''));
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive$/));
  });

  it('says once which space was lost when a listed one is taken away', async () => {
    takenOffTeam();
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive$/));
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith({ description: 'You no longer have access to Research.' });
  });

  it('says a linked space is not available when it was never listed', async () => {
    vi.mocked(toast).mockClear();
    stub([personal, org]);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=team-gone' });
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive$/));
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith({ description: 'That Drive space is not available to you.' });
  });

  describe('trash', () => {
    const item = {
      trash_id: 't1', entries: 1, deleted_at: '2026-11-20T00:00:00Z', deleted_by: 'u1', deleter: { user_id: 'u1', yours: false, user_name: 'Dana' },
      entry: { id: 'e1', path: 'a.md', name: 'a.md', kind: 'file', size: 1 },
    };
    const open = async (route: string) => {
      vi.mocked(listTrash).mockResolvedValue({ items: [item], more: false } as never);
      renderWithProviders(<Drive />, { route });
      await screen.findByText('a.md');
    };

    it('offers emptying and deleting for good in the personal space', async () => {
      stub([personal, org, team]);
      await open('/drive?trash=1');
      expect(screen.getByRole('button', { name: 'Empty trash' })).toBeInTheDocument();
      expect(screen.getByRole('button', { name: /Delete .*a\.md.* for good/ })).toBeInTheDocument();
    });

    it('keeps Restore and says how items leave where the caller is not a manager', async () => {
      stub([personal, org, { ...team, manager: false }]);
      await open('/drive?space=sp-team&trash=1');
      expect(screen.getByRole('button', { name: 'Restore' })).toBeInTheDocument();
      expect(screen.queryByRole('button', { name: 'Empty trash' })).toBeNull();
      expect(screen.queryByRole('button', { name: /for good/ })).toBeNull();
      expect(screen.getByText("Only the team's admins can delete for good here.")).toBeInTheDocument();
    });

    it('says items expire on their own in the organization space', async () => {
      stub([personal, { ...org, manager: false }, team]);
      await open('/drive?space=sp-org&trash=1');
      expect(screen.queryByRole('button', { name: 'Empty trash' })).toBeNull();
      expect(screen.getByText('Items here are deleted for good when their time in the trash ends.')).toBeInTheDocument();
    });

    it("carries neither another space's rows nor its open Empty trash into the trash it moves to", async () => {
      stub([personal, org, team]);
      vi.mocked(purgeTrash).mockClear();
      // The team's trash never answers, so only rows carried over could show under its title.
      vi.mocked(listTrash).mockImplementation((space) => (
        space === 'sp-team' ? new Promise(() => {}) : Promise.resolve({ items: [item], more: false } as never)
      ));
      function ToTeamTrash() {
        const navigate = useNavigate();
        return <button type="button" onClick={() => navigate('/drive?space=sp-team&trash=1')}>to team trash</button>;
      }
      renderWithProviders(<><Drive /><ToTeamTrash /></>, { route: '/drive?trash=1' });
      await screen.findByText('a.md');
      fireEvent.click(screen.getByRole('button', { name: 'Empty trash' }));
      expect(screen.getByText('Delete 1 item for good? This cannot be undone.')).toBeInTheDocument();
      fireEvent.click(screen.getByRole('button', { name: 'to team trash' }));
      expect(await screen.findByText('Research trash')).toBeInTheDocument();
      expect(screen.queryByText('Delete 1 item for good? This cannot be undone.')).toBeNull();
      expect(screen.queryByText('a.md')).toBeNull();
      expect(purgeTrash).not.toHaveBeenCalled();
    });

    it('stays in the trash it moved to when a restore made in the last one lands', async () => {
      stub([personal, org, team]);
      let land!: (restored: Awaited<ReturnType<typeof restoreTrash>>) => void;
      vi.mocked(restoreTrash).mockReturnValue(new Promise((resolve) => { land = resolve; }));
      vi.mocked(listTrash).mockImplementation((space) => (
        space === 'sp-team' ? new Promise(() => {}) : Promise.resolve({ items: [item], more: false } as never)
      ));
      function ToTeamTrash() {
        const navigate = useNavigate();
        return <button type="button" onClick={() => navigate('/drive?space=sp-team&trash=1')}>to team trash</button>;
      }
      renderWithProviders(<><Drive /><ToTeamTrash /><Where /></>, { route: '/drive?trash=1' });
      await screen.findByText('a.md');
      fireEvent.click(screen.getByRole('button', { name: 'Restore' }));
      await vi.waitFor(() => expect(restoreTrash).toHaveBeenCalledWith('personal', 't1'));
      fireEvent.click(screen.getByRole('button', { name: 'to team trash' }));
      await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-team&trash=1$/));
      // Followed, it would take the person out of the team's trash to the personal file's folder.
      await act(async () => land([{ ...item.entry, kind: 'file' }] as never));
      expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-team&trash=1$/);
    });
  });
});
