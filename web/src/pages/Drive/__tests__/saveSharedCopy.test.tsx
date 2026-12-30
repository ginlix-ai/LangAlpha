/**
 * "Save a copy" of a file shared by link: where it may go, a workspace whose
 * computer is off started first, and what the toasts say of how it went.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { api, ApiError } from '@/api/client';
import { getSpaces, listEntries } from '@/api/drive';
import { toast } from '@/components/ui/use-toast';
import { useSharedWorkspaces } from '@/hooks/useSharedWorkspaces';
import { runAuthResets } from '@/lib/authResets';
import { renderWithProviders } from '@/test/utils';
import SaveSharedCopy from '../SaveSharedCopy';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(), listEntries: vi.fn(),
}));
vi.mock('@/hooks/useSharedWorkspaces', () => ({ useSharedWorkspaces: vi.fn() }));
const loading = { dismiss: vi.fn(), update: vi.fn() };
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn(() => loading) }));

const usage = { bytes: 0, entries: 0, max_bytes: 1, max_entries: 1, max_file_bytes: 1 };
const base = { created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14, manager: true, purpose: 'files', can_publish: false, team_id: null };
const personal = { ...base, id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', usage: { ...usage, pool_bytes: null } };
const team = { ...base, id: 'sp-team', kind: 'team', name: 'Equity Research', folder: 'team-equity', usage: { ...usage, pool_bytes: 0 } };
const folder = (path: string) => ({ id: path, path, name: path.split('/').pop(), kind: 'folder' });
const workspace = (workspace_id: string, name: string, status = 'running', is_home = false) => ({ workspace_id, name, status, is_home });

const answer = (data: unknown) => ({ data, status: 200, statusText: 'OK', headers: {} });
const refusal = (status: number, detail?: unknown) =>
  new ApiError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', { status, data: detail ? { detail } : {}, statusText: '', headers: {} });

/** The server: whether the account has a Drive, its workspaces, whether the link opens, and how it answers a start and a copy. */
let hasDrive: boolean;
let own: ReturnType<typeof workspace>[];
let linkOpens: boolean;
let start: () => Promise<unknown>;
let copy: () => Promise<unknown>;
const START = '/api/v1/workspaces/ws-off/start';
const COPY = '/api/v1/share-links/chip/copy';
const posts = () => vi.mocked(api.post).mock.calls.map(([url]) => url);

beforeEach(() => {
  vi.restoreAllMocks();
  vi.clearAllMocks();
  hasDrive = true;
  linkOpens = true;
  own = [workspace('ws-home', 'Home', 'running', true), workspace('ws1', 'Semis'), workspace('ws-off', 'Earnings season', 'stopped')];
  start = async () => ({ status: 'running' });
  copy = async () => ({ kind: 'drive', space: 'personal', path: 'Chip map.md', name: null });
  vi.mocked(getSpaces).mockResolvedValue([personal, team] as never);
  vi.mocked(listEntries).mockImplementation(async (space) => [folder(space === 'personal' ? 'Reports' : 'Coverage')] as never);
  // `ws1` is the person's own and shared with others: it is on both lists.
  vi.mocked(useSharedWorkspaces).mockReturnValue({ data: { workspaces: [workspace('ws1', 'Semis'), workspace('ws-team', 'Desk')].map((ws) => ({ workspace: ws })) } } as never);
  vi.mocked(toast).mockReturnValue(loading as never);
  vi.spyOn(api, 'get').mockImplementation(async (url: string) => {
    if (url === '/api/v1/features') return answer({ features: hasDrive ? [{ key: 'drive', enabled: true }] : [] }) as never;
    if (url === '/api/v1/workspaces') return answer({ workspaces: own, total: own.length }) as never;
    if (url === '/api/v1/share-links/chip/opens' && linkOpens) return answer({ kind: 'file', name: 'Chip map.md', place: null }) as never;
    throw refusal(404);
  });
  vi.spyOn(api, 'post').mockImplementation(async (url: string) => answer(await (url === COPY ? copy() : start())) as never);
});

const onOpen = vi.fn();
const onClose = vi.fn();
/** The dialog, once its places are read. */
async function ask() {
  renderWithProviders(<SaveSharedCopy code="chip" name="Chip map.md" onClose={onClose} onOpen={onOpen} />);
  await screen.findByRole('option', { name: 'Earnings season' });
  if (hasDrive) await screen.findByRole('option', { name: 'Reports' });
  return screen.getByRole('dialog', { name: 'Save a copy of Chip map.md' });
}
const pick = (name: string) => fireEvent.click(screen.getByRole('option', { name }));
const places = () => screen.getAllByRole('option').map((el) => el.textContent);
const note = () => screen.getByTestId('save-shared-note').textContent;
const submit = () => act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save a copy' })); });
const sentTo = () => vi.mocked(api.post).mock.calls.filter(([url]) => url === COPY).map(([, body]) => (body as { to: unknown }).to);
const lastToast = () => vi.mocked(toast).mock.calls.at(-1)![0] as unknown as { title: string; description?: string; variant?: string; action: { props: { onClick: () => void } } };

describe('Save a copy: where to', () => {
  it("lists each Drive and each workspace once, without Home, on the person's own Drive to begin with", async () => {
    await ask();
    expect(places()).toEqual(['Personal', 'Reports', 'Equity Research', 'Semis', 'Earnings season', 'Desk']);
    expect(screen.getByRole('option', { selected: true })).toHaveTextContent('Personal');
    expect(note()).toBe('Only you can open it there.');
  });

  it('says its Drives could not be read, and reads them again', async () => {
    vi.mocked(getSpaces).mockRejectedValue(refusal(500));
    renderWithProviders(<SaveSharedCopy code="chip" name="Chip map.md" onClose={onClose} onOpen={onOpen} />);
    const retry = await screen.findByRole('button', { name: 'Retry' });
    expect(screen.getByRole('button', { name: 'Save a copy' })).toBeDisabled();
    vi.mocked(getSpaces).mockResolvedValue([personal, team] as never);
    fireEvent.click(retry);
    expect(await screen.findByRole('option', { name: 'Personal' })).toBeInTheDocument();
  });

  it('says the workspaces shared with the person could not be read, beside those that were', async () => {
    const refetch = vi.fn();
    vi.mocked(useSharedWorkspaces).mockReturnValue({ data: undefined, isError: true, refetch } as never);
    await ask();
    expect(places()).toEqual(['Personal', 'Reports', 'Equity Research', 'Semis', 'Earnings season']);
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  it('opens the picked Drive to its folders, says who can open it there, and saves into the folder picked', async () => {
    await ask();
    pick('Equity Research');
    expect(await screen.findByRole('option', { name: 'Coverage' })).toBeInTheDocument();
    expect(screen.queryByRole('option', { name: 'Reports' })).toBeNull();
    expect(note()).toBe('Everyone in Equity Research can open and change it there.');
    pick('Coverage');
    await submit();
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(sentTo()).toEqual([{ kind: 'drive', space: 'sp-team', folder: 'Coverage' }]);
    expect(lastToast().title).toBe('Saved Chip map.md to Coverage');
  });

  it('offers workspaces alone to someone with no Drive, the first one picked', async () => {
    hasDrive = false;
    const dialog = await ask();
    expect(places()).toEqual(['Semis', 'Earnings season', 'Desk']);
    expect(within(dialog).queryByText('Drive')).toBeNull();
    expect(getSpaces).not.toHaveBeenCalled();
    copy = async () => ({ kind: 'workspace', workspace_id: 'ws1', path: 'Chip map.md', name: 'Semis' });
    await submit();
    expect(sentTo()).toEqual([{ kind: 'workspace', workspace_id: 'ws1' }]);
  });

  it('has nowhere to save to with neither, and offers no save', async () => {
    hasDrive = false;
    own = [];
    vi.mocked(useSharedWorkspaces).mockReturnValue({ data: undefined } as never);
    renderWithProviders(<SaveSharedCopy code="chip" name="Chip map.md" onClose={onClose} onOpen={onOpen} />);
    await vi.waitFor(() => expect(api.get).toHaveBeenCalledWith('/api/v1/workspaces', expect.anything()));
    expect(screen.getByRole('button', { name: 'Save a copy' })).toBeDisabled();
  });
});

describe('Save a copy: what goes with it', () => {
  it.each([
    ['report.HTM', true],
    ['Chip map.markdown', true],
    ['capex.csv', false],
  ])('says of %s whether what it uses is saved too', (name, withFiles) => {
    renderWithProviders(<SaveSharedCopy code="chip" name={name} onClose={onClose} onOpen={onOpen} />);
    expect(screen.queryByText(/^Images and data it uses are saved with it/) !== null).toBe(withFiles);
  });
});

describe('Save a copy: how it went', () => {
  it('names the copy as it was saved, and opens it from the toast', async () => {
    // One of its name was there: the server saved beside it.
    copy = async () => ({ kind: 'drive', space: 'personal', path: 'Reports/Chip map (2).md', name: null });
    await ask();
    pick('Reports');
    await submit();
    expect(posts()).toEqual([COPY]);
    expect(loading.dismiss).toHaveBeenCalled();
    expect(lastToast().title).toBe('Saved Chip map (2).md to Reports');
    lastToast().action.props.onClick();
    const at = new URL(onOpen.mock.calls[0][0], 'http://x');
    expect([at.pathname, at.searchParams.get('file')]).toEqual(['/drive', 'Reports/Chip map (2).md']);
  });

  it('starts a computer that is off before it copies, and opens the copy in the workspace', async () => {
    let started!: () => void;
    start = () => new Promise((resolve) => { started = () => resolve({ status: 'running' }); });
    copy = async () => ({ kind: 'workspace', workspace_id: 'ws-off', path: 'Chip map.md', name: 'Earnings season' });
    await ask();
    pick('Earnings season');
    expect(note()).toBe('Its computer is off and will start first.');
    await submit();
    expect(posts()).toEqual([START]);
    await act(async () => started());
    await vi.waitFor(() => expect(posts()).toEqual([START, COPY]));
    expect(sentTo()).toEqual([{ kind: 'workspace', workspace_id: 'ws-off' }]);
    await vi.waitFor(() => expect(lastToast().title).toBe('Saved Chip map.md to Earnings season'));
    lastToast().action.props.onClick();
    expect(onOpen).toHaveBeenCalledWith('/chat/ws-off?file=Chip+map.md');
  });

  it('copies nothing when the computer does not start, and says why', async () => {
    start = async () => { throw refusal(503, 'The computer could not be started'); };
    await ask();
    pick('Earnings season');
    await submit();
    expect(posts()).toEqual([START]);
    expect(lastToast()).toMatchObject({ variant: 'destructive', title: 'Could not save a copy of Chip map.md', description: 'The computer could not be started' });
  });

  it('says a link stopped meanwhile no longer opens', async () => {
    copy = async () => { throw refusal(404, 'Shared link not found'); };
    await ask();
    linkOpens = false;
    await submit();
    await vi.waitFor(() => expect(lastToast()).toMatchObject({
      variant: 'destructive', title: 'Could not save a copy of Chip map.md', description: expect.stringMatching(/^This link no longer opens for you/),
    }));
    expect(loading.dismiss).toHaveBeenCalled();
  });

  it.each([
    [404, 'Workspace not found'],
    [413, 'A file here is at most 50 MB'],
  ])("gives a workspace's own reason for a refusal (%i), not the link's", async (status, reason) => {
    copy = async () => { throw refusal(status, reason); };
    await ask();
    pick('Semis');
    await submit();
    await vi.waitFor(() => expect(lastToast()).toMatchObject({ variant: 'destructive', title: 'Could not save a copy of Chip map.md', description: reason }));
  });

  it('sends no copy for an account signed out while the computer started', async () => {
    start = async () => { runAuthResets(); return {}; };
    await ask();
    pick('Earnings season');
    await submit();
    expect(posts()).toEqual([START]);
    expect(toast).toHaveBeenCalledTimes(1);
    expect(loading.dismiss).toHaveBeenCalled();
  });

  it("opens nothing from its toast for whoever signed in since", async () => {
    await ask();
    await submit();
    runAuthResets();
    lastToast().action.props.onClick();
    expect(onOpen).not.toHaveBeenCalled();
  });

  it('tells no refusal to whoever signed in while the link was read again', async () => {
    copy = async () => { throw refusal(404, 'Workspace not found'); };
    await ask();
    pick('Semis');
    const get = vi.mocked(api.get).getMockImplementation()!;
    vi.mocked(api.get).mockImplementation(async (...args) => {
      if (args[0].endsWith('/opens')) runAuthResets();
      return get(...args);
    });
    await submit();
    await vi.waitFor(() => expect(loading.dismiss).toHaveBeenCalled());
    expect(toast).toHaveBeenCalledTimes(1);
  });
});
