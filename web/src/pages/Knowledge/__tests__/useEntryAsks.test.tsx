import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import type { KnowledgeEntry } from '@/types/knowledge';
import type { PublishToKnowledgeProps } from '@/components/knowledge/PublishToKnowledgeDialog';
import { canUpdate, useEntryAsks } from '../components/useEntryAsks';

const state: { root: { data?: Pick<DriveEntry, 'id' | 'path'>; isError?: boolean } } = { root: {} };
const toasted = vi.fn();
const shown = vi.fn();
const placed = vi.fn();
const lookedUp = vi.fn();

vi.mock('@/components/knowledge/LazyPublishToKnowledge', () => ({
  PublishToKnowledge: (props: PublishToKnowledgeProps) => {
    shown(props);
    return <div data-testid="publish" />;
  },
}));
vi.mock('@/pages/Drive/components/DriveDialogs', () => ({
  PlaceDialog: (props: { ask: unknown }) => {
    placed(props.ask);
    return props.ask ? <div data-testid="place" /> : null;
  },
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: (t: unknown) => toasted(t) }));
vi.mock('@/pages/Drive/useDriveActions', () => ({ useDriveActions: () => ({ place: vi.fn() }) }));
vi.mock('@/hooks/useKnowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useKnowledge')>()),
  useUnpublishKnowledgeEntry: () => ({ mutateAsync: vi.fn() }),
}));
vi.mock('@/hooks/useDrive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useDrive')>()),
  useDriveSpaces: () => ({ data: [] }),
  useDriveEntryById: (space: string | null, id: string | null) => {
    lookedUp(space, id);
    return state.root;
  },
}));

const entry: KnowledgeEntry = {
  root_entry_id: 'root-1', path: 'Q3 notes.md', kind: 'file', memo: false, title: 'Q3 notes', summary: '',
  publisher_id: 'u-1', publisher_name: 'Mia', yours: true, may_change: true, seq: 2,
  published_at: '2026-11-01T00:00:00Z', first_published_at: '2026-10-01T00:00:00Z',
  source: { kind: 'drive', space_id: 'sp-own', entry_id: 'f-1', path: 'Q3 notes.md' }, source_changed: true,
};

function Asks() {
  const asks = useEntryAsks('sp-kb');
  return (
    <>
      <button type="button" onClick={() => asks.update(entry)}>update</button>
      <button type="button" onClick={() => asks.save(entry)}>save</button>
      {asks.dialogs}
    </>
  );
}

afterEach(() => {
  state.root = {};
  shown.mockReset();
  placed.mockReset();
  lookedUp.mockReset();
  toasted.mockReset();
});

describe('useEntryAsks', () => {
  it('opens a publish update on the entry in its base, from its own source', () => {
    renderWithProviders(<Asks />);
    fireEvent.click(screen.getByRole('button', { name: 'update' }));
    expect(screen.getByTestId('publish')).toBeInTheDocument();
    expect(shown).toHaveBeenLastCalledWith(expect.objectContaining({ update: { space: 'sp-kb', entry } }));
    expect(shown.mock.lastCall?.[0]).not.toHaveProperty('target');
  });

  it('saves to the Drive through its own copy dialog, once the entry is read as a Drive entry', () => {
    renderWithProviders(<Asks />);
    fireEvent.click(screen.getByRole('button', { name: 'save' }));
    expect(lookedUp).toHaveBeenCalledWith('sp-kb', 'root-1');
    expect(screen.queryByTestId('place')).toBeNull();
    state.root = { data: { id: 'root-1', path: 'Q3 notes.md' } };
    fireEvent.click(screen.getByRole('button', { name: 'save' }));
    expect(screen.getByTestId('place')).toBeInTheDocument();
    expect(placed).toHaveBeenLastCalledWith({ mode: 'copy', entry: state.root.data });
  });

  it('says so when the entry could not be read to save it', () => {
    state.root = { isError: true };
    renderWithProviders(<Asks />);
    fireEvent.click(screen.getByRole('button', { name: 'save' }));
    expect(toasted).toHaveBeenCalledWith(expect.objectContaining({ variant: 'destructive', title: "Couldn't read Q3 notes to save it to your Drive." }));
    expect(screen.queryByTestId('place')).toBeNull();
  });
});

describe('canUpdate', () => {
  it('offers an update only from a source the server can still reach', () => {
    expect(canUpdate(entry)).toBe(true);
    expect(canUpdate({ ...entry, source_changed: false })).toBe(true);
    // Gone, or in a space the publisher no longer reaches: the server cannot read an update from it.
    expect(canUpdate({ ...entry, source_changed: null })).toBe(false);
    expect(canUpdate({ ...entry, source: { kind: 'thread', thread_id: 't-1' }, source_changed: null })).toBe(true);
    expect(canUpdate({ ...entry, may_change: false })).toBe(false);
    expect(canUpdate({ ...entry, source: null })).toBe(false);
  });
});
