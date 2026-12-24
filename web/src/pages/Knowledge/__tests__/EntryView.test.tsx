import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { Route, Routes, useLocation } from 'react-router';
import { renderWithProviders } from '@/test/utils';
import { fillLocation, type DriveLocation } from '@/lib/driveLinks';
import type { KnowledgeEntry } from '@/types/knowledge';
import { EntryView } from '../components/EntryView';

const onBack = vi.fn();

vi.mock('@/hooks/useNarrowContainer', () => ({ useNarrowContainer: () => false }));
vi.mock('../components/useEntryAsks', () => ({
  canUpdate: () => false,
  useEntryAsks: () => ({ save: vi.fn(), update: vi.fn(), unpublish: vi.fn(), dialogs: null }),
}));
// The Drive's view is stood in for by the ways out of it the entry decides on.
vi.mock('@/pages/Drive/DriveView', () => ({
  DriveView: ({ navigate, loc, within }: { navigate: (to: DriveLocation) => void; loc: DriveLocation; within: { name: string } }) => (
    <>
      <div data-testid="shown">{`${loc.file ?? ''}|${loc.dir ?? ''}|${within.name}`}</div>
      <button type="button" onClick={() => navigate({ trash: true })}>to trash</button>
      <button type="button" onClick={() => navigate({ dir: '' })}>to above</button>
      <button type="button" onClick={() => navigate({ space: null, dir: 'Notes' })}>to personal</button>
      <button type="button" onClick={() => navigate({ file: 'Q3 notes.md', version: 2 })}>to version</button>
    </>
  ),
}));

const entry: KnowledgeEntry = {
  root_entry_id: 'root-1', path: 'Q3 notes.md', kind: 'file', memo: false, title: 'Q3 notes', summary: '',
  publisher_id: 'u-1', publisher_name: 'Mia', yours: true, may_change: true, seq: 1,
  published_at: '2026-11-01T00:00:00Z', first_published_at: '2026-11-01T00:00:00Z', source: null, source_changed: null,
};

function Where() {
  const loc = useLocation();
  return <div data-testid="where">{loc.pathname + loc.search}</div>;
}

function renderEntry(at: DriveLocation = {}) {
  return renderWithProviders(
    <>
      <Routes>
        <Route path="/drive" element={<EntryView space="sp-kb" entry={entry} at={fillLocation(at)} onBack={onBack} />} />
        <Route path="*" element={null} />
      </Routes>
      <Where />
    </>,
    { route: '/drive?space=sp-kb&entry=root-1' },
  );
}

describe('EntryView', () => {
  it("opens the knowledge base's trash in the Drive, where the entry's own place cannot be", () => {
    renderEntry();
    fireEvent.click(screen.getByRole('button', { name: 'to trash' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/drive?space=sp-kb&trash=1');
    expect(onBack).not.toHaveBeenCalled();
  });

  it('keeps a move inside the entry in the Drive address of its base, the entry named beside it', () => {
    renderEntry();
    fireEvent.click(screen.getByRole('button', { name: 'to version' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/drive?space=sp-kb&entry=root-1&file=Q3+notes.md&v=2');
    expect(onBack).not.toHaveBeenCalled();
  });

  it("opens the person's own Drive for a move to an explicit null space, not back to the list", () => {
    renderEntry();
    fireEvent.click(screen.getByRole('button', { name: 'to personal' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/drive?dir=Notes');
    expect(onBack).not.toHaveBeenCalled();
  });

  it('goes back to the list for a move out of the entry', () => {
    renderEntry();
    fireEvent.click(screen.getByRole('button', { name: 'to above' }));
    expect(onBack).toHaveBeenCalledTimes(1);
  });

  it('shows the entry, headed by its title, for an address outside it', () => {
    renderEntry({ dir: 'another folder' });
    expect(screen.getByTestId('shown')).toHaveTextContent('Q3 notes.md||Q3 notes');
  });
});
