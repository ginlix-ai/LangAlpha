import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { KnowledgeEntry, KnowledgePublication } from '@/types/knowledge';
import { EntryHistory } from '../components/EntryHistory';

const state: { data: KnowledgePublication[] | undefined } = { data: undefined };

vi.mock('@/hooks/useKnowledge', () => ({
  useKnowledgeHistory: () => ({ data: state.data, error: null, refetch: vi.fn() }),
}));

const entry = (over: Partial<KnowledgeEntry> = {}): KnowledgeEntry => ({
  root_entry_id: 'root-1', path: 'Q3 notes.md', kind: 'file', memo: false, title: 'Q3 notes', summary: '',
  publisher_id: 'u-2', publisher_name: 'Mia', yours: false, may_change: false, seq: 2,
  published_at: '2026-11-02T00:00:00Z', first_published_at: '2026-11-01T00:00:00Z', source: null, source_changed: null, ...over,
});

const publication = (seq: number, over: Partial<KnowledgePublication> = {}): KnowledgePublication => ({
  publication_id: `p-${seq}`, seq, title: 'Q3 notes', summary: '', note: null, publisher_id: 'u-2', publisher_name: 'Mia', yours: false,
  published_at: '2026-11-0' + seq + 'T00:00:00Z', source: null,
  files: [{ entry_id: 'f-1', path: 'Q3 notes.md', seq, live: true }], ...over,
});

function renderHistory(e: KnowledgeEntry, onOpen = vi.fn()) {
  renderWithProviders(<EntryHistory space="sp-org" entry={e} shown={{ path: null, version: null }} onOpen={onOpen} />);
  return onOpen;
}

afterEach(() => {
  state.data = undefined;
});

describe('EntryHistory', () => {
  it('lists the newest version first, marks it Current and shows the note', () => {
    state.data = [publication(2, { note: 'Added the outlook' }), publication(1, { yours: true })];
    renderHistory(entry());
    const versions = screen.getAllByText(/^Version \d$/).map((el) => el.textContent);
    expect(versions).toEqual(['Version 2', 'Version 1']);
    expect(screen.getAllByText('Current')).toHaveLength(1);
    expect(screen.getByText('Added the outlook')).toBeInTheDocument();
    expect(screen.getByText(/^Mia, /)).toBeInTheDocument();
    expect(screen.getByText(/^You, /)).toBeInTheDocument();
  });

  it('opens an older version of a file at its number, and the latest as the head', () => {
    state.data = [publication(2), publication(1)];
    const onOpen = renderHistory(entry());
    fireEvent.click(screen.getByRole('button', { name: 'Version 1' }));
    expect(onOpen).toHaveBeenLastCalledWith('Q3 notes.md', 1);
    fireEvent.click(screen.getByRole('button', { name: 'Version 2' }));
    expect(onOpen).toHaveBeenLastCalledWith('Q3 notes.md', null);
  });

  it('lists a folder\'s files, and a file a later publish dropped is not a button', () => {
    state.data = [
      publication(2, { files: [{ entry_id: 'f-1', path: 'Playbooks/a.md', seq: 2, live: true }] }),
      publication(1, {
        files: [
          { entry_id: 'f-1', path: 'Playbooks/a.md', seq: 1, live: true },
          { entry_id: 'f-2', path: 'Playbooks/b.md', seq: 1, live: false },
        ],
      }),
    ];
    const onOpen = renderHistory(entry({ kind: 'folder', path: 'Playbooks' }));
    // A folder's versions are not buttons; its files are.
    expect(screen.queryByRole('button', { name: 'Version 1' })).toBeNull();
    expect(screen.getAllByRole('button', { name: 'a.md' })).toHaveLength(2);
    expect(screen.queryByRole('button', { name: 'b.md' })).toBeNull();
    expect(screen.getByText('b.md')).toBeInTheDocument();
    expect(screen.getByText(/left out of later versions/)).toBeInTheDocument();
    const [latest, older] = screen.getAllByRole('button', { name: 'a.md' });
    fireEvent.click(latest);
    expect(onOpen).toHaveBeenLastCalledWith('Playbooks/a.md', null);
    fireEvent.click(older);
    expect(onOpen).toHaveBeenLastCalledWith('Playbooks/a.md', 1);
  });
});
