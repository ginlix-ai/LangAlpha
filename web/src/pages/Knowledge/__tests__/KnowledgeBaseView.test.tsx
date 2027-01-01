import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { Route, Routes, useLocation } from 'react-router';
import { renderWithProviders } from '@/test/utils';
import type { DriveSpace } from '@/types/drive';
import type { KnowledgeEntry } from '@/types/knowledge';
import { KnowledgeBaseView } from '../KnowledgeBaseView';

const state: {
  spaces: DriveSpace[];
  entries: KnowledgeEntry[];
  /** The entry a link asked for, read on its own. */
  linked: { data?: KnowledgeEntry; error?: unknown };
} = { spaces: [], entries: [], linked: {} };
const linkedAsked = vi.fn();

vi.mock('@/components/knowledge/LazyPublishToKnowledge', () => ({
  PublishToKnowledge: ({ into, onClose }: { into?: string; onClose: () => void }) => (
    <button type="button" data-testid="publish-into" onClick={onClose}>{into}</button>
  ),
}));
vi.mock('@/hooks/useKnowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useKnowledge')>()),
  useKnowledgeEntry: (space: string | null, root: string | null) => {
    linkedAsked(space, root);
    return { data: state.linked.data, error: state.linked.error ?? null, refetch: vi.fn() };
  },
  useKnowledgeEntries: () => ({
    data: { pages: [{ entries: state.entries, next_cursor: null }] },
    isPending: false, isFetching: false, hasNextPage: false, isFetchingNextPage: false, isFetchNextPageError: false,
    error: null, refetch: vi.fn(), fetchNextPage: vi.fn(),
  }),
  useUnpublishKnowledgeEntry: () => ({ mutateAsync: vi.fn() }),
}));
vi.mock('@/hooks/useDrive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useDrive')>()),
  useDriveList: () => ({ data: [] }),
  useDriveSpaces: () => ({ data: state.spaces, isPending: false, isSuccess: true, error: null }),
}));
vi.mock('../components/EntryView', () => ({
  EntryView: ({ space, entry }: { space: string; entry: KnowledgeEntry }) => <div data-testid="entry-view">{space}:{entry.title}</div>,
}));
vi.mock('@/hooks/useAccount', () => ({ useAccount: () => ({ organizationLabel: 'Northfield' }) }));

const org: DriveSpace = {
  id: 'sp-org', kind: 'org', name: 'Northfield', folder: 'kb-org', team_id: null, can_publish: true, manager: false, purpose: 'knowledge',
  created_at: '2026-11-01T00:00:00Z', usage: { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 },
  change_seq: 0, trash_days: 14,
};

const personal: DriveSpace = { ...org, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', purpose: 'files', manager: true };
const team: DriveSpace = { ...org, id: 'sp-team-kb', kind: 'team', name: 'Research', folder: 'kb-team-research', team_id: 't-1' };

const entry = (over: Partial<KnowledgeEntry> = {}): KnowledgeEntry => ({
  root_entry_id: 'root-1', path: 'Q3 notes.md', kind: 'file', memo: false, title: 'Q3 notes', summary: 'Quarter in review',
  publisher_id: 'u-2', publisher_name: 'Mia', yours: false, may_change: false, seq: 1,
  published_at: new Date().toISOString(), first_published_at: new Date().toISOString(), source: null, source_changed: null, ...over,
});

function Where() {
  const loc = useLocation();
  return <div data-testid="where">{loc.pathname + loc.search}</div>;
}

function renderPage(route = '/drive?space=sp-org', space = state.spaces.find((s) => s.id === 'sp-org') ?? org) {
  return renderWithProviders(
    <>
      <Routes>
        <Route path="/drive" element={<KnowledgeBaseView space={space} />} />
        <Route path="*" element={null} />
      </Routes>
      <Where />
    </>,
    { route },
  );
}

beforeEach(() => {
  state.spaces = [personal, org];
});

afterEach(() => {
  state.entries = [];
  state.linked = {};
  linkedAsked.mockReset();
});

describe('KnowledgeBaseView', () => {
  it('titles the base with the Drive\'s space menu, marked as a knowledge base', () => {
    renderPage();
    expect(screen.getByRole('heading', { name: /^Knowledge base ?Northfield$/ })).toBeInTheDocument();
    expect(screen.getByTestId('drive-space-switcher')).toHaveTextContent('Northfield');
    expect(screen.getByText(/documents everyone at Northfield shares/)).toBeInTheDocument();
  });

  it('switches to a files space or another base from its menu', async () => {
    state.spaces = [personal, org, team];
    renderPage();
    fireEvent.keyDown(screen.getByTestId('drive-space-switcher'), { key: 'Enter' });
    expect(await screen.findByText('Knowledge bases')).toBeInTheDocument();
    expect(screen.getByRole('menuitemradio', { name: /Organization/ })).toHaveAttribute('aria-checked', 'true');
    fireEvent.click(screen.getByRole('menuitemradio', { name: /Research/ }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-team-kb$/);
  });

  it('opens the person\'s own Drive from the files space in its menu', async () => {
    renderPage();
    fireEvent.keyDown(screen.getByTestId('drive-space-switcher'), { key: 'Enter' });
    fireEvent.click(await screen.findByRole('menuitemradio', { name: /Personal/ }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive$/);
  });

  it('writes a base named by its folder by its id, keeping the entry', () => {
    renderPage('/drive?space=kb-org&entry=root-1');
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-org&entry=root-1$/);
  });

  it('starts a publish into the base from its header, or from its list while that is empty', async () => {
    renderPage();
    expect(screen.getByText('Nothing published yet')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Choose from Drive' }));
    expect(await screen.findByTestId('publish-into')).toHaveTextContent('sp-org');
    fireEvent.click(screen.getByTestId('publish-into'));
    expect(screen.queryByTestId('publish-into')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByTestId('publish-into')).toBeInTheDocument();
  });

  it('offers no publish to someone who cannot', () => {
    renderPage(undefined, { ...org, can_publish: false });
    expect(screen.getByText('Nothing published yet')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Choose from Drive' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Publish' })).toBeNull();
  });

  it('lists each entry with its title, summary, publisher and kind, and opens one in the Drive', () => {
    state.entries = [
      entry(),
      entry({ root_entry_id: 'root-2', path: 'Playbooks', kind: 'folder', title: 'Playbooks', summary: 'How we work', publisher_name: 'Sam' }),
    ];
    renderPage();
    expect(screen.getByText('Q3 notes')).toBeInTheDocument();
    expect(screen.getByText('Quarter in review')).toBeInTheDocument();
    expect(screen.getByText(/^Published by Mia/)).toBeInTheDocument();
    expect(screen.getByText(/^Published by Sam/)).toBeInTheDocument();
    expect(screen.getByText('File')).toBeInTheDocument();
    expect(screen.getByText('Folder')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Playbooks' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-org&entry=root-2$/);
  });

  it('opens the entry a link names, read on its own, in the base it names', () => {
    state.linked = { data: entry({ root_entry_id: 'old-root', title: 'Old notes' }) };
    renderPage('/drive?space=sp-org&entry=old-root');
    expect(linkedAsked).toHaveBeenCalledWith('sp-org', 'old-root');
    expect(screen.getByTestId('entry-view')).toHaveTextContent('sp-org:Old notes');
  });

  it('opens the entry a Drive address of a place in it names, there', () => {
    state.linked = { data: entry({ root_entry_id: 'root-3', path: 'playbooks', title: 'Playbooks' }) };
    renderPage('/drive?space=sp-org&file=playbooks%2Fearnings.md');
    expect(linkedAsked).toHaveBeenCalledWith('sp-org', 'playbooks');
    expect(screen.getByTestId('entry-view')).toHaveTextContent('sp-org:Playbooks');
  });

  it('says the entry is no longer published when the read is a 404', () => {
    state.linked = { error: { response: { status: 404 } } };
    renderPage('/drive?space=sp-org&entry=gone');
    expect(screen.getByText('This entry is no longer published.')).toBeInTheDocument();
    expect(screen.queryByTestId('entry-view')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Back to the knowledge base' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-org$/);
  });

  it('says the entry is gone when a refetch finds it unpublished, though the last read is kept', () => {
    state.linked = { data: entry({ root_entry_id: 'old-root' }), error: { response: { status: 404 } } };
    renderPage('/drive?space=sp-org&entry=old-root');
    expect(screen.getByText('This entry is no longer published.')).toBeInTheDocument();
    expect(screen.queryByTestId('entry-view')).toBeNull();
  });

  it("offers its managers the base's trash, where unpublished entries wait, and no one else", () => {
    renderPage(undefined, { ...org, manager: true });
    fireEvent.click(screen.getByRole('button', { name: 'Trash' }));
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=sp-org&trash=1$/);
  });

  it('shows a member no trash', () => {
    renderPage();
    expect(screen.queryByRole('button', { name: 'Trash' })).toBeNull();
  });
});
