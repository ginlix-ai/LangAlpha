/**
 * The files others shared with the person by link, on the Drive page: the
 * list, one open beside it, and what takes a file off it again. The server is
 * a list and two reads per link; what draws a file's own content is a stub.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { useLocation } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { api, ApiError } from '@/api/client';
import { getChanges, getEntry, getSpaces, listEntries, listVersions } from '@/api/drive';
import type { LinkOpens } from '@/api/linkOpens';
import type { SharedWithMe } from '@/api/sharedWithMe';
import { toast } from '@/components/ui/use-toast';
import { runAuthResets } from '@/lib/authResets';
import { getSharedMetadata, type SharedPublicFileMetadata } from '@/pages/SharedChat/api';
import { renderWithProviders } from '@/test/utils';
import Drive from '../Drive';

const screenIs = vi.hoisted(() => ({ phone: false }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => screenIs.phone }));
// Others share only where there are others: the hosted app.
vi.mock('@/config/hostMode', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/config/hostMode')>()),
  isPlatformMode: true,
}));
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ isInitialized: true, isLoggedIn: true, userId: 'u1' }) }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(), listEntries: vi.fn(), getChanges: vi.fn(), getEntry: vi.fn(), listVersions: vi.fn(),
}));
vi.mock('@/pages/SharedChat/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/SharedChat/api')>()),
  getSharedMetadata: vi.fn(),
}));
// Its press stands in for a frame whose document stopped answering.
vi.mock('@/pages/SharedChat/SharedVersion', () => ({
  SharedVersion: ({ code, onStale }: { code: string; onStale: () => void }) => (
    <button type="button" onClick={onStale}>content of {code}</button>
  ),
}));

const refusal = (status: number) => new ApiError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', { status, data: {}, statusText: '', headers: {} });
const answer = (data: unknown) => ({ data, status: 200, statusText: 'OK', headers: {} });
const codeIn = (url: string) => /\/(?:shared-with-me|share-links)\/([^/]+)/.exec(url)?.[1] ?? '';

const row = (code: string, name: string, over: Partial<SharedWithMe> = {}): SharedWithMe => ({
  code, name, audience: 'team', audience_name: 'Research', shared_by: 'Mei', updated_at: '2026-11-20T00:00:00Z', opened_at: '2026-11-21T00:00:00Z', ...over,
});
const opensAs = (name: string, over: Partial<LinkOpens> = {}): LinkOpens => ({
  kind: 'file', name, audience: 'team', audience_name: 'Research', shared_by: 'Mei', place: null, ...over,
});

/** What the server holds: the person's list, and what each link opens as (none answers 404). */
let list: SharedWithMe[];
let links: Record<string, LinkOpens>;
let listFails: ApiError | null;

const usage = { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 };
const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files' as const, can_publish: false, team_id: null };
const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', usage: { ...usage, pool_bytes: null } };
const team = { ...base, id: 'sp-team', kind: 'team', name: 'Research', folder: 'team-research', usage: { ...usage, pool_bytes: 0 } };
const file = {
  id: 'e1', path: 'research/aapl.md', name: 'aapl.md', kind: 'file', size: 0, sha256: null, content_type: null, is_text: false,
  version: 1, created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, note: null, undo_until: null, memo: null,
};

beforeEach(() => {
  vi.restoreAllMocks();
  vi.clearAllMocks();
  screenIs.phone = false;
  listFails = null;
  list = [row('chip', 'Chip map.md', { opened_at: null }), row('capex', 'capex.csv', { audience: 'public', audience_name: null, shared_by: null })];
  links = { chip: opensAs('Chip map.md'), capex: opensAs('capex.csv', { audience: 'public', audience_name: null, shared_by: null }) };
  vi.mocked(getSpaces).mockResolvedValue([personal, team] as never);
  vi.mocked(listEntries).mockResolvedValue([]);
  vi.mocked(getEntry).mockResolvedValue(file as never);
  vi.mocked(getChanges).mockResolvedValue({ cursor: 0, entries: [], resync: false } as never);
  vi.mocked(listVersions).mockResolvedValue({ versions: [], history_bytes: 0, too_large_for_history: false, clearable: 0 });
  vi.mocked(getSharedMetadata).mockImplementation(async (code) => {
    if (!links[code]) throw refusal(404);
    return {
      kind: 'file', access: 'public', artifact_id: code, name: links[code].name, path: links[code].name, title: null, seq: 1,
      frame_base: '/api/v1/artifacts/g/x/', isolated: false, expires_in: 43200,
    } as unknown as SharedPublicFileMetadata;
  });
  vi.spyOn(api, 'get').mockImplementation(async (url: string) => {
    if (url === '/api/v1/shared-with-me') {
      if (listFails) throw listFails;
      return answer({ files: [...list], truncated: false }) as never;
    }
    if (url.endsWith('/opens') && links[codeIn(url)]) return answer(links[codeIn(url)]) as never;
    throw refusal(404);
  });
  vi.spyOn(api, 'put').mockImplementation(async (url: string) => {
    const code = codeIn(url);
    const was = list.find((f) => f.code === code) ?? row(code, links[code]?.name ?? '');
    list = [{ ...was, opened_at: '2026-11-22T00:00:00Z' }, ...list.filter((f) => f.code !== code)];
    return answer(null) as never;
  });
  vi.spyOn(api, 'delete').mockImplementation(async (url: string) => {
    list = list.filter((f) => f.code !== codeIn(url));
    return answer(null) as never;
  });
});

function Where() {
  const loc = useLocation();
  return <output data-testid="where">{loc.pathname + loc.search}</output>;
}
const open = (route: string) => renderWithProviders(<><Drive /><Where /></>, { route });
const where = () => screen.getByTestId('where').textContent;
const shared = (code: string) => screen.findByTestId(`shared-row-${code}`);
const opener = (el: HTMLElement) => within(el).getAllByRole('button')[0];
const isNew = (el: HTMLElement) => within(el).queryByText('Not opened yet') !== null;
const choose = async (part: HTMLElement, name: string, item: string) => {
  fireEvent.keyDown(within(part).getByRole('button', { name: `More for ${name}` }), { key: 'Enter' });
  fireEvent.click(await screen.findByRole('menuitem', { name: item }));
};
/** The last toast's action, pressed. */
const pressToast = () => {
  const { action } = vi.mocked(toast).mock.calls.at(-1)![0] as unknown as { action: { props: { onClick: () => void } } };
  return act(async () => action.props.onClick());
};

describe('Shared with me: the list', () => {
  it('says who shared each file and with whom, and marks only one not opened', async () => {
    open('/drive?shared=1');
    const chip = await shared('chip');
    expect(within(chip).getByTitle('Mei')).toBeInTheDocument();
    expect(within(chip).getByTitle('Research')).toBeInTheDocument();
    expect(isNew(chip)).toBe(true);
    // A link open to anyone names no one.
    const capex = await shared('capex');
    expect(within(capex).getByTitle('Public link')).toBeInTheDocument();
    expect(within(capex).getByTitle('Anyone')).toBeInTheDocument();
    expect(isNew(capex)).toBe(false);
  });

  it("is a view of the person's own Drive alone, where an open file of theirs is left", async () => {
    open('/drive?file=research%2Faapl.md');
    fireEvent.click(await screen.findByRole('button', { name: 'Shared with me' }));
    await shared('chip');
    expect(where()).toBe('/drive?shared=1&pane=1');
  });

  it("is not offered in a team's Drive", async () => {
    open('/drive?space=sp-team');
    expect(await screen.findByRole('button', { name: 'Memos' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Shared with me' })).toBeNull();
  });

  it('says what shows up here while nothing has', async () => {
    list = [];
    open('/drive?shared=1');
    expect(await screen.findByText(/^Nothing yet\. Files shared with your teams show up here/)).toBeInTheDocument();
  });

  it('says it could not load, and loads when asked again', async () => {
    listFails = refusal(403);
    open('/drive?shared=1');
    const retry = await screen.findByRole('button', { name: 'Retry' });
    expect(screen.queryByText(/^Nothing yet/)).toBeNull();
    listFails = null;
    fireEvent.click(retry);
    expect(await shared('chip')).toBeInTheDocument();
  });
});

describe('Shared with me: a file open beside the list', () => {
  it('opens from its row, view only, and is no longer new, closed too', async () => {
    open('/drive?shared=1');
    fireEvent.click(opener(await shared('chip')));
    expect(await screen.findByText('content of chip')).toBeInTheDocument();
    expect(where()).toBe('/drive?shared=1&link=chip');
    expect(screen.getByText('Shared by Mei with Research · View only')).toBeInTheDocument();
    await vi.waitFor(() => expect(api.put).toHaveBeenCalledWith('/api/v1/shared-with-me/chip'));
    fireEvent.click(screen.getByRole('button', { name: 'Close file' }));
    await vi.waitFor(() => expect(where()).toBe('/drive?shared=1'));
    await vi.waitFor(async () => expect(isNew(await shared('chip'))).toBe(false));
  });

  it('puts a link opened by its address on the list', async () => {
    links.rate = opensAs('Rate cuts.html', { audience: 'public', audience_name: null, shared_by: null });
    open('/drive?shared=1&link=rate');
    expect(await screen.findByText('content of rate')).toBeInTheDocument();
    expect(screen.getByText('Public link · View only')).toBeInTheDocument();
    expect(await shared('rate')).toBeInTheDocument();
  });

  it.each([
    ['a file of a Drive the person is in', { place: { kind: 'drive', space: 'team-research', path: 'research/aapl.md', name: 'Research' } }, '/drive?space=sp-team&file=research%2Faapl.md'],
    ['a file of a workspace the person is in', { place: { kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Earnings' } }, '/chat/ws1?file=q3.md'],
    ['a chat', { kind: 'thread' }, '/shared/there'],
  ])('goes on to where %s opens, and never lists it as shared', async (_what, over, to) => {
    links.there = opensAs('aapl.md', over as Partial<LinkOpens>);
    // The Drive page alone is on screen, so an address outside it is only read here.
    open('/drive?shared=1&link=there');
    await vi.waitFor(() => expect(where()).toBe(to));
    expect(api.put).not.toHaveBeenCalled();
    expect(screen.queryByText('content of there')).toBeNull();
  });

  it('says a link that is gone no longer opens, and reads the list again, which drops its row', async () => {
    open('/drive?shared=1&link=chip');
    await screen.findByText('content of chip');
    // The read that follows noting it is done, so only the stop can drop the row.
    await vi.waitFor(() => expect(list[0].opened_at).toBe('2026-11-22T00:00:00Z'));
    await vi.waitFor(() => expect(vi.mocked(api.get).mock.calls.filter(([url]) => url === '/api/v1/shared-with-me')).toHaveLength(2));
    await act(async () => {});
    // Stopped while it is open: its frame stops answering, and the link is asked about again.
    delete links.chip;
    list = list.filter((f) => f.code !== 'chip');
    fireEvent.click(screen.getByText('content of chip'));
    expect(await screen.findByText(/^This link no longer opens for you/)).toBeInTheDocument();
    expect(screen.queryByText('content of chip')).toBeNull();
    await vi.waitFor(() => expect(screen.queryByTestId('shared-row-chip')).toBeNull());
    expect(await shared('capex')).toBeInTheDocument();
  });

  it('says so of a link that never opened for the person, and notes nothing', async () => {
    open('/drive?shared=1&link=nosuch');
    expect(await screen.findByText(/^This link no longer opens for you/)).toBeInTheDocument();
    expect(api.put).not.toHaveBeenCalled();
  });

  it('on a phone takes the whole view, with a way back to the list', async () => {
    screenIs.phone = true;
    open('/drive?shared=1&link=chip');
    expect(await screen.findByText('content of chip')).toBeInTheDocument();
    expect(screen.queryByTestId('shared-row-chip')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Back to Shared with me' }));
    expect(await shared('chip')).toBeInTheDocument();
    expect(where()).toBe('/drive?shared=1');
  });
});

describe('Shared with me: taking a file off the list', () => {
  const removed = (code: string) => vi.waitFor(() => expect(api.delete).toHaveBeenCalledWith(`/api/v1/shared-with-me/${code}`));

  it("closes the file from its own menu, and the toast's Undo puts it back", async () => {
    open('/drive?shared=1&link=chip');
    await screen.findByText('content of chip');
    await choose(screen.getByRole('region', { name: 'Chip map.md' }), 'Chip map.md', 'Remove from this list');
    await removed('chip');
    await vi.waitFor(() => expect(where()).toBe('/drive?shared=1&pane=1'));
    expect(screen.queryByText('content of chip')).toBeNull();
    await vi.waitFor(() => expect(screen.queryByTestId('shared-row-chip')).toBeNull());

    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ title: 'Removed Chip map.md from this list' }));
    await pressToast();
    expect(await shared('chip')).toBeInTheDocument();
  });

  it('leaves another file open when a row is taken off', async () => {
    open('/drive?shared=1&link=chip');
    await screen.findByText('content of chip');
    await choose(await shared('capex'), 'capex.csv', 'Remove from this list');
    await removed('capex');
    await vi.waitFor(() => expect(screen.queryByTestId('shared-row-capex')).toBeNull());
    expect(where()).toBe('/drive?shared=1&link=chip');
    expect(screen.getByText('content of chip')).toBeInTheDocument();
  });

  it('puts the row back and says so when the server refuses', async () => {
    open('/drive?shared=1');
    const row = await shared('capex');
    const rows = () => screen.getAllByTestId(/^shared-row-/).map((el) => el.dataset.testid);
    const before = rows();
    // The list cannot be read again either.
    vi.mocked(api.delete).mockRejectedValue(refusal(500));
    vi.mocked(api.get).mockRejectedValue(refusal(403));
    await choose(row, 'capex.csv', 'Remove from this list');
    await vi.waitFor(() => expect(toast).toHaveBeenLastCalledWith({ variant: 'destructive', title: 'Could not change the list' }));
    expect(rows()).toEqual(before);
  });

  it("puts no row of the last account's back on this one's list", async () => {
    open('/drive?shared=1');
    const row = await shared('capex');
    let refuse!: (err: ApiError) => void;
    vi.mocked(api.delete).mockReturnValue(new Promise((_, reject) => { refuse = reject; }));
    vi.mocked(api.get).mockRejectedValue(refusal(403));
    await choose(row, 'capex.csv', 'Remove from this list');
    await vi.waitFor(() => expect(api.delete).toHaveBeenCalled());
    runAuthResets();
    // Past the tick in which the list tells the view it changed.
    await act(async () => { refuse(refusal(500)); await new Promise((r) => setTimeout(r, 20)); });
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ variant: 'destructive' }));
    expect(screen.queryByTestId('shared-row-capex')).toBeNull();
  });
});
