import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry, DriveTrashItem } from '@/types/drive';
import { DriveTrash } from '../components/DriveTrash';
import { ListFoot } from '../components/ListFoot';
import { DriveContext, type DriveContextValue } from '../driveContext';
import type { DriveActions } from '../useDriveActions';
import { askStub, knowledgeHere } from './spaceFixture';

/**
 * A knowledge base's trash holds what was unpublished: its managers see it
 * and purge it, nobody restores it (only publishing again brings an entry
 * back), and members never see it at all.
 */

const item = {
  trash_id: 't1',
  entry: { id: 'e1', path: 'Q3 notes.md', name: 'Q3 notes.md', kind: 'file' } as DriveEntry,
  entries: 1,
  deleted_at: new Date().toISOString(),
  deleted_by: null,
  deleter: null,
} as DriveTrashItem;

vi.mock('@/hooks/useDrive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useDrive')>()),
  useDriveSpaces: () => ({ data: [], isPending: false, error: null }),
  useDriveTrash: () => ({ data: { items: [item], more: false }, isLoading: false, isFetching: false, isPlaceholderData: false, error: null, refetch: vi.fn() }),
}));

function inKnowledgeBase(manages: boolean, go = vi.fn()) {
  const ctx = {
    here: knowledgeHere('kb', manages),
    actions: { pending: {}, purge: vi.fn(), restoreFromTrash: vi.fn() } as unknown as DriveActions,
    go, open: vi.fn(), trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(),
    showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
  } as DriveContextValue;
  return ({ children }: { children: React.ReactNode }) => <DriveContext value={ctx}>{children}</DriveContext>;
}

describe("a knowledge base's trash", () => {
  it('is never offered to a member', () => {
    const Here = inKnowledgeBase(false);
    renderWithProviders(<Here><ListFoot usage={null} /></Here>);
    expect(screen.queryByRole('button', { name: 'Trash' })).toBeNull();
  });

  it('is offered to a manager', () => {
    const go = vi.fn();
    const Here = inKnowledgeBase(true, go);
    renderWithProviders(<Here><ListFoot usage={null} /></Here>);
    fireEvent.click(screen.getByRole('button', { name: 'Trash' }));
    expect(go).toHaveBeenCalledWith({ trash: true });
  });

  it('lets a manager delete for good, never restore', () => {
    const Here = inKnowledgeBase(true);
    renderWithProviders(<Here><DriveTrash trashDays={14} trashBytes={null} onRestored={vi.fn()} /></Here>);
    expect(screen.getByText('Q3 notes.md')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Restore' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Delete Q3 notes.md for good' })).toBeInTheDocument();
    expect(screen.getByText(/To bring an entry back, publish it again/)).toBeInTheDocument();
  });
});
