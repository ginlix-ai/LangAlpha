import { fireEvent, screen } from '@testing-library/react';
import { useLocation } from 'react-router';
import i18n from 'i18next';
import { describe, expect, it, vi } from 'vitest';
import { getChanges, getSpaces, listEntries, listMemos, listTrash } from '@/api/drive';
import { listKnowledgeEntries } from '@/api/knowledge';
import { fillLocation } from '@/lib/driveLinks';
import { renderWithProviders } from '@/test/utils';
import type { DriveSpace } from '@/types/drive';
import Drive from '../Drive';
import { DriveView } from '../DriveView';
import { SpacePicker } from '../components/SpaceSwitcher';
import { spaceInView } from '../driveSpaces';

/**
 * The knowledge bases are spaces of the Drive: its page's space menu lists
 * them after the files spaces and shows a picked one in the knowledge base's
 * own view. The chat's panel and the move and copy dialog keep to files.
 */

vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(),
  listEntries: vi.fn(),
  getChanges: vi.fn(),
  listMemos: vi.fn(),
  listTrash: vi.fn(),
}));
vi.mock('@/api/knowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/knowledge')>()),
  listKnowledgeEntries: vi.fn(),
}));

function Where() {
  const loc = useLocation();
  return <output data-testid="where">{loc.pathname + loc.search}</output>;
}

const usage = { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 };
const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files' as const, can_publish: false, team_id: null };
const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', usage: { ...usage, pool_bytes: null } } as DriveSpace;
const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research', usage: { ...usage, pool_bytes: 0 } } as DriveSpace;
const kbOrg = { ...base, id: 'kb-org', kind: 'org', name: 'Acme', folder: 'kb-org', purpose: 'knowledge', manager: false, usage: { ...usage, pool_bytes: 0 } } as DriveSpace;
const kbTeam = { ...base, id: 'kb-team', kind: 'team', name: 'Desk', folder: 'kb-team-desk', purpose: 'knowledge', usage: { ...usage, pool_bytes: 0 } } as DriveSpace;

function stub(spaces: DriveSpace[]) {
  vi.mocked(getSpaces).mockResolvedValue(spaces as never);
  vi.mocked(listEntries).mockResolvedValue([]);
  vi.mocked(listMemos).mockResolvedValue({ memos: [], next: null });
  vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
  vi.mocked(listKnowledgeEntries).mockResolvedValue({ entries: [], next_cursor: null });
}

async function openMenu() {
  fireEvent.keyDown(await screen.findByTestId('drive-space-switcher'), { key: 'Enter' });
  return screen.findAllByRole('menuitemradio');
}

describe('Drive page: knowledge bases', () => {
  it('lists the knowledge bases after the files spaces, and opens a picked one in its own view', async () => {
    stub([personal, team, kbOrg, kbTeam]);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive' });
    const rows = await openMenu();
    expect(rows.map((r) => r.textContent)).toEqual(['Personal', 'Research', 'Organization', 'Desk']);
    expect(screen.getByText('Knowledge bases')).toBeInTheDocument();
    expect(screen.getByTestId('drive-space-knowledge-org')).toHaveTextContent('Organization');
    fireEvent.click(screen.getByTestId('drive-space-knowledge-org'));
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=kb-org$/));
    expect(await screen.findByText('Nothing is published here yet.')).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Acme' })).toBeInTheDocument();
    expect(screen.getByText('Knowledge base')).toBeInTheDocument();
    expect(listKnowledgeEntries).toHaveBeenCalledWith('kb-org', undefined);
  });

  it('offers the menu with the person\'s own space and a knowledge base alone', async () => {
    stub([personal, kbOrg]);
    renderWithProviders(<Drive />, { route: '/drive' });
    const rows = await openMenu();
    expect(rows.map((r) => r.textContent)).toEqual(['Personal', 'Organization']);
  });

  it("keeps a knowledge base's trash in the Drive's own view, and leaves it for the base", async () => {
    stub([personal, kbTeam]);
    vi.mocked(listTrash).mockResolvedValue({
      items: [{
        trash_id: 't1', entries: 1, deleted_at: '2026-11-20T00:00:00Z', deleted_by: null, deleter: null,
        entry: { id: 'e1', path: 'a.md', name: 'a.md', kind: 'file', size: 1 },
      }],
      more: false,
    } as never);
    renderWithProviders(<><Drive /><Where /></>, { route: '/drive?space=kb-team&trash=1' });
    expect(await screen.findByText('a.md')).toBeInTheDocument();
    expect(screen.queryByText('Nothing is published here yet.')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Back to the knowledge base' }));
    await vi.waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent(/^\/drive\?space=kb-team$/));
    expect(await screen.findByText('Nothing is published here yet.')).toBeInTheDocument();
  });
});

describe("the chat panel's Drive and the move dialog", () => {
  it('list no knowledge base in the panel', async () => {
    stub([personal, team, kbOrg]);
    renderWithProviders(<DriveView loc={fillLocation({})} navigate={vi.fn()} host="panel" single={false} />);
    const rows = await openMenu();
    expect(rows.map((r) => r.textContent)).toEqual(['Personal', 'Research']);
    expect(screen.queryByText('Knowledge bases')).toBeNull();
  });

  it('keep the panel\'s title plain with one files space beside a knowledge base', async () => {
    stub([personal, kbOrg]);
    renderWithProviders(<DriveView loc={fillLocation({})} navigate={vi.fn()} host="panel" single={false} />);
    expect(await screen.findByRole('heading', { name: 'Drive' })).toBeInTheDocument();
    expect(screen.queryByTestId('drive-space-switcher')).toBeNull();
  });

  it('offer no knowledge base to move or copy into', async () => {
    const here = spaceInView(i18n.t, [personal, team, kbOrg], null);
    renderWithProviders(<SpacePicker spaces={here.spaces ?? []} value={personal} orgName="Acme" onPick={vi.fn()} />);
    fireEvent.keyDown(screen.getByTestId('drive-place-space'), { key: 'Enter' });
    const rows = await screen.findAllByRole('menuitemradio');
    expect(rows.map((r) => r.textContent)).toEqual(['Personal', 'Research']);
  });
});
