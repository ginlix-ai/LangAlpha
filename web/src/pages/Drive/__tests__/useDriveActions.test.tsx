import { act } from '@testing-library/react';
import type { ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { copyEntry, getSpaces, listEntries, moveEntry, restoreTrash, trashEntry } from '@/api/drive';
import { DriveUploadFailed } from '@/api/driveUploads';
import { queryKeys } from '@/lib/queryKeys';
import { toast } from '@/components/ui/use-toast';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveEntry, DriveSpace } from '@/types/drive';
import { dropDraft, keepDraft } from '../driveDrafts';
import { useDriveActions } from '../useDriveActions';
import { actionsViewStub } from './spaceFixture';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  trashEntry: vi.fn(),
  moveEntry: vi.fn(),
  copyEntry: vi.fn(),
  getSpaces: vi.fn(),
  listEntries: vi.fn(),
  restoreTrash: vi.fn(),
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

beforeEach(() => vi.resetAllMocks());

describe('useDriveActions: Undo on the toast of a file moved to the trash', () => {
  it('restores in the space the file was deleted in, after the person moved to another', async () => {
    vi.mocked(trashEntry).mockResolvedValue('t1');
    vi.mocked(restoreTrash).mockResolvedValue([]);
    let space = 'sp-a';
    const { result, rerender } = renderHookWithProviders(() => useDriveActions(space, null, actionsViewStub()));
    await act(() => result.current.trash({ id: 'e1', path: 'a.md', name: 'a.md', kind: 'file' } as DriveEntry));
    expect(trashEntry).toHaveBeenCalledWith('sp-a', 'a.md');
    const undo = vi.mocked(toast).mock.calls[0][0].action as ReactElement<{ onClick: () => void }>;

    space = 'sp-b';
    rerender();
    await act(async () => undo.props.onClick());
    expect(restoreTrash).toHaveBeenCalledWith('sp-a', 't1');
  });
});

describe('useDriveActions: a move to another space, or a copy', () => {
  const usage = { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 };
  const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files' as const, can_publish: false, team_id: null, usage };
  const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal' } as DriveSpace;
  const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research' } as DriveSpace;
  const entry = { id: 'e1', path: 'notes/a.md', name: 'a.md', kind: 'file', size: 1 } as DriveEntry;
  const action = (n = 0) => vi.mocked(toast).mock.calls[n][0].action as ReactElement<{ onClick: () => void }>;

  function setup(spaces = [personal, team]) {
    vi.mocked(getSpaces).mockResolvedValue(spaces);
    let space = 'personal';
    const handlers = { onMoved: vi.fn(), onLeft: vi.fn(), open: vi.fn(), unsaved: vi.fn(() => false) };
    const view = renderHookWithProviders(() => useDriveActions(space, null, handlers));
    const toTeam = () => {
      space = 'sp-team';
      view.rerender();
    };
    return { ...view, handlers, onMoved: handlers.onMoved, toTeam };
  }

  it('leaves the entry, and its toast opens the folder it went to in that space after the view moved', async () => {
    vi.mocked(moveEntry).mockResolvedValue({ ...entry, path: 'research/a.md' });
    const { result, handlers, onMoved, toTeam } = setup();
    await vi.waitFor(() => expect(getSpaces).toHaveBeenCalled());
    await act(() => result.current.place('move', entry, 'research', team));

    expect(moveEntry).toHaveBeenCalledWith('personal', 'notes/a.md', 'research/a.md', { toSpace: 'sp-team' });
    expect(handlers.onLeft).toHaveBeenCalledWith('notes/a.md');
    expect(onMoved).not.toHaveBeenCalled();
    expect(vi.mocked(toast).mock.calls[0][0].title).toBe('Moved to research in Research');

    toTeam();
    await act(async () => action().props.onClick());
    expect(handlers.open).toHaveBeenCalledWith({ space: 'sp-team', dir: 'research' });
  });

  it('holds a move to another space while an edit to the file is not saved', async () => {
    const { result, handlers } = setup();
    handlers.unsaved.mockReturnValue(true);
    expect(await act(() => result.current.place('move', entry, 'research', team))).toEqual({ ok: false });
    expect(handlers.unsaved).toHaveBeenCalledWith('notes/a.md');
    expect(moveEntry).not.toHaveBeenCalled();
    expect(vi.mocked(toast).mock.calls[0][0]).toMatchObject({
      title: 'Could not move it',
      description: 'It has changes that are not saved. Save or discard them, then move it.',
    });
    // Inside the space the file stays the file, and the edit with it.
    vi.mocked(moveEntry).mockResolvedValue({ ...entry, path: 'research/a.md' });
    expect(await act(() => result.current.place('move', entry, 'research', personal))).toMatchObject({ ok: true });
  });

  it('holds a move to another space while a draft is kept for the file, its editor left', async () => {
    keepDraft(entry.id, { base: { sha: 'h1', content: 'a' }, draft: 'mine', note: '', sitting: 's1' });
    try {
      const { result } = setup();
      expect(await act(() => result.current.place('move', entry, 'research', team))).toEqual({ ok: false });
      expect(moveEntry).not.toHaveBeenCalled();
      expect(vi.mocked(toast).mock.calls[0][0]).toMatchObject({
        title: 'Could not move it',
        description: 'It has changes that are not saved. Save or discard them, then move it.',
      });
      // Inside the space the draft stays with the file by its id.
      vi.mocked(moveEntry).mockResolvedValue({ ...entry, path: 'research/a.md' });
      expect(await act(() => result.current.place('move', entry, 'research', personal))).toMatchObject({ ok: true });
    } finally {
      dropDraft(entry.id);
    }
  });

  describe('a folder moved to another space, with drafts kept by id', () => {
    const folder = { id: 'f1', path: 'notes', name: 'notes', kind: 'folder', size: null } as DriveEntry;
    const kept = (id: string) => keepDraft(id, { base: { sha: 'h1', content: 'a' }, draft: 'mine', note: '', sitting: 's1' });
    afterEach(() => {
      dropDraft(entry.id);
      dropDraft('e7');
    });

    it('is held while a file under it has a kept draft', async () => {
      kept(entry.id);
      vi.mocked(listEntries).mockResolvedValue([entry, { ...entry, id: 'e2', path: 'notes/b.md', name: 'b.md' }]);
      const { result } = setup();
      expect(await act(() => result.current.place('move', folder, 'research', team))).toEqual({ ok: false });
      expect(listEntries).toHaveBeenCalledTimes(1);
      expect(listEntries).toHaveBeenCalledWith('personal', 'notes', true);
      expect(moveEntry).not.toHaveBeenCalled();
      expect(vi.mocked(toast).mock.calls[0][0]).toMatchObject({
        title: 'Could not move it',
        description: 'It has changes that are not saved. Save or discard them, then move it.',
      });
    });

    it('moves without reading under it while no draft is kept', async () => {
      vi.mocked(moveEntry).mockResolvedValue({ ...folder, path: 'research/notes' });
      const { result } = setup();
      expect(await act(() => result.current.place('move', folder, 'research', team))).toMatchObject({ ok: true });
      expect(listEntries).not.toHaveBeenCalled();
      expect(moveEntry).toHaveBeenCalledWith('personal', 'notes', 'research/notes', { toSpace: 'sp-team' });
    });

    it('reads under it once and moves it when the kept draft is for a file elsewhere', async () => {
      kept('e7');
      vi.mocked(listEntries).mockResolvedValue([entry]);
      vi.mocked(moveEntry).mockResolvedValue({ ...folder, path: 'research/notes' });
      const { result } = setup();
      expect(await act(() => result.current.place('move', folder, 'research', team))).toMatchObject({ ok: true });
      expect(listEntries).toHaveBeenCalledTimes(1);
      expect(moveEntry).toHaveBeenCalledWith('personal', 'notes', 'research/notes', { toSpace: 'sp-team' });
    });

    it('moves nothing when what is under it cannot be read', async () => {
      kept('e7');
      vi.mocked(listEntries).mockRejectedValue(new Error('offline'));
      const { result } = setup();
      expect(await act(() => result.current.place('move', folder, 'research', team))).toEqual({ ok: false });
      expect(moveEntry).not.toHaveBeenCalled();
      // Said as a move that failed is.
      expect(vi.mocked(toast).mock.calls[0][0]).toMatchObject({ variant: 'destructive', title: 'Could not move it' });
    });
  });

  it('keeps a move inside the space as it was: followed, no toast', async () => {
    vi.mocked(moveEntry).mockResolvedValue({ ...entry, path: 'research/a.md' });
    const { result, handlers, onMoved } = setup();
    await act(() => result.current.place('move', entry, 'research', personal));
    expect(moveEntry).toHaveBeenCalledWith('personal', 'notes/a.md', 'research/a.md', { toSpace: undefined });
    expect(onMoved).toHaveBeenCalledWith('notes/a.md', 'research/a.md');
    expect(handlers.onLeft).not.toHaveBeenCalled();
    expect(toast).not.toHaveBeenCalled();
  });

  it('copies beside a taken name, and names the space for a copy at its root', async () => {
    vi.mocked(copyEntry).mockResolvedValue({ ...entry, path: 'a (2).md' });
    const { result, handlers } = setup();
    await act(() => result.current.place('copy', entry, '', team));

    expect(copyEntry).toHaveBeenCalledWith('personal', 'notes/a.md', 'a.md', { toSpace: 'sp-team', keepBoth: true });
    expect(handlers.onLeft).not.toHaveBeenCalled();
    expect(vi.mocked(toast).mock.calls[0][0].title).toBe('Copied to Research');
    await act(async () => action().props.onClick());
    expect(handlers.open).toHaveBeenCalledWith({ space: 'sp-team', dir: null });
  });

  it('says nothing of a copy made beside its original, which shows in the list', async () => {
    vi.mocked(copyEntry).mockResolvedValue({ ...entry, path: 'notes/a (2).md' });
    const { result } = setup();
    await act(() => result.current.place('copy', entry, 'notes', personal));
    expect(copyEntry).toHaveBeenCalledWith('personal', 'notes/a.md', 'notes/a.md', { toSpace: undefined, keepBoth: true });
    expect(toast).not.toHaveBeenCalled();
  });

  it("words a refusal by the destination's room, not the space in view's", async () => {
    vi.mocked(copyEntry).mockRejectedValue(new DriveUploadFailed('over_quota', ''));
    // The dialog hands over the space as the list reads it, the same render's data.
    const pooled = { ...team, usage: { ...usage, max_bytes: 10, pool_bytes: 10 } };
    const { result, queryClient } = setup([personal, pooled]);
    await vi.waitFor(() => expect(queryClient.getQueryState(queryKeys.drive.spaces())?.status).toBe('success'));
    await act(() => new Promise((r) => setTimeout(r, 0)));
    await act(() => result.current.place('copy', entry, '', pooled));
    expect(vi.mocked(toast).mock.calls[0][0]).toMatchObject({ variant: 'destructive', title: expect.stringContaining('your organization shares') });
  });
});
