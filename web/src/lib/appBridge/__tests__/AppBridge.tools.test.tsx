import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { onlineManager, QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AppBridge } from '../AppBridge';
import { callPageTool, type ToolVerdict } from '../pageTools';
import { isToolGrant, type Scope } from '../protocol';
import { PREFERENCE_MUTATION_KEY } from '@/hooks/useUpdatePreferences';

/** A page reading the user's connectors: what it is asked for, and what comes back. */

const post = vi.fn();
const grant = vi.fn();
const held = { granted: new Set<string>() };

vi.mock('react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('react-router')>()),
  useNavigate: () => vi.fn(),
}));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../useAppScopes', () => ({ useAppScopes: () => ({ granted: held.granted, grant }) }));
vi.mock('@/api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/client')>();
  return { ...actual, api: Object.assign(Object.create(actual.api), { post: (...args: unknown[]) => post(...args) }) };
});

const LIST = 'mcp:draw/listBoards';
const SAVE = 'mcp:draw/save';
const verdict = (tool: string, over: Partial<ToolVerdict> = {}): ToolVerdict =>
  ({ server: 'draw', tool, name: tool, access: 'read', connector: 'c1', label: 'Draw', reason: null, code: null, ...over });

let frame: HTMLIFrameElement;
let posted: ReturnType<typeof vi.fn>;
let verdicts: ToolVerdict[];
let answer: () => Promise<unknown>;

function mount(workspaceId: string | null = 'ws') {
  const queryClient = new QueryClient();
  const ui = () => (
    <QueryClientProvider client={queryClient}>
      <AppBridge frameRef={{ current: frame }} src={`${window.location.origin}/page.html`} sandbox="allow-scripts" grantKey="pg" workspaceId={workspaceId} subject="page" />
    </QueryClientProvider>
  );
  const view = render(ui());
  return { queryClient, update: () => view.rerender(ui()) };
}

function send(data: Record<string, unknown>) {
  act(() => {
    window.dispatchEvent(new MessageEvent('message', { data: { la: 1, ...data }, origin: 'null', source: frame.contentWindow }));
  });
}

const sent = (type: string) => posted.mock.calls.map(([m]) => m as Record<string, unknown>).filter((m) => m.type === type);
const calls = () => post.mock.calls.filter(([url]) => String(url).endsWith('/call'));
const ask = (id: string, tool = 'listBoards') =>
  send({ type: 'req', id, method: 'mcp.call', params: { server: 'draw', tool, arguments: { n: 1 } } });
const answered = (id: string) => waitFor(() => {
  const res = sent('res').find((m) => m.id === id);
  expect(res).toBeTruthy();
  return res as { ok: boolean; data?: unknown; error?: { code: string; message: string } };
});

beforeEach(() => {
  frame = document.createElement('iframe');
  document.body.appendChild(frame);
  posted = vi.fn();
  frame.contentWindow!.postMessage = posted as unknown as Window['postMessage'];
  vi.clearAllMocks();
  held.granted = new Set();
  verdicts = [verdict('listBoards')];
  answer = async () => ({ data: { data: [1], as_of: '2026-07-15T00:00:00Z' } });
  post.mockImplementation((url: string) => (url.endsWith('/tools') ? Promise.resolve({ data: { tools: verdicts } }) : answer()));
});
afterEach(() => frame.remove());

describe("a page reading the user's connectors", () => {
  it('asks for a connector once however many of its tools the page reads', async () => {
    verdicts = [verdict('listBoards'), verdict('getBoard')];
    mount();
    send({ type: 'hello', scopes: [LIST, 'mcp:draw/getBoard'] });
    expect(await screen.findByRole('region')).toHaveTextContent('This page asks to read your Draw data.');
    const allow = screen.getByRole('button', { name: 'Allow' });
    await waitFor(() => expect(allow).toBeEnabled());
    fireEvent.click(allow);
    expect(grant).toHaveBeenCalledWith([`${LIST}@c1`, 'mcp:draw/getBoard@c1']);
  });

  it('names a tool that may do more, and keeps the answer apart', async () => {
    verdicts = [verdict('save', { access: 'ask' })];
    // Allowed back when it was known to only read.
    held.granted = new Set([`${SAVE}@c1`]);
    mount();
    send({ type: 'hello', scopes: [SAVE] });
    expect(await screen.findByRole('region')).toHaveTextContent('This page asks to use save in Draw, which may change things there.');
  });

  it('answers a tool the user allowed, and the same call again from the same answer', async () => {
    held.granted = new Set([`${LIST}@c1`]);
    mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('r1');
    expect(await answered('r1')).toMatchObject({ ok: true, data: { data: [1], asOf: '2026-07-15T00:00:00Z' } });
    ask('r2');
    await answered('r2');
    expect(calls()).toEqual([[
      '/api/v1/workspaces/ws/mcp/page-reads/call',
      { server: 'draw', tool: 'listBoards', connector: 'c1', arguments: { n: 1 }, allowed_by_name: false },
    ]]);
  });

  it("keeps the answer, and calls the tool, by its server's name for it", async () => {
    // Allowed when the page's spelling was the server's own name for another tool.
    verdicts = [verdict('save', { access: 'ask', name: 'sa-ve' })];
    held.granted = new Set([`${SAVE}@c1!`]);
    const { update } = mount();
    send({ type: 'hello', scopes: [SAVE] });
    expect(await screen.findByRole('region')).toHaveTextContent('use sa-ve in Draw');
    held.granted = new Set(['mcp:draw/sa-ve@c1!']);
    update();
    ask('r1', 'save');
    expect(await answered('r1')).toMatchObject({ ok: true });
    expect(calls()[0]![1]).toMatchObject({ tool: 'sa-ve', allowed_by_name: true });
  });

  it('gives no answer to a read whose leave was taken back while it ran, asked before its tools were checked or not', async () => {
    held.granted = new Set([`${LIST}@c1`]);
    let arrive = (_: unknown) => {};
    answer = () => new Promise((resolve) => { arrive = resolve; });
    const { update } = mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('1');
    await waitFor(() => expect(calls()).toHaveLength(1));
    held.granted = new Set();
    update();
    await act(async () => arrive({ data: { data: [1], as_of: '2026-07-15T00:00:00Z' } }));
    expect((await answered('1')).error?.code).toBe('scope');
  });

  it('never gives one account\'s answer for another at the same address', async () => {
    const other = { ...verdict('listBoards'), server: 'draw2' };
    verdicts = [verdict('listBoards'), other];
    held.granted = new Set([`${LIST}@c1`, 'mcp:draw2/listBoards@c1']);
    mount();
    send({ type: 'hello', scopes: [LIST, 'mcp:draw2/listBoards'] });
    ask('r1');
    await answered('r1');
    send({ type: 'req', id: 'r2', method: 'mcp.call', params: { server: 'draw2', tool: 'listBoards', arguments: { n: 1 } } });
    await answered('r2');
    expect(calls().map(([, body]) => (body as { server: string }).server)).toEqual(['draw', 'draw2']);
  });

  it('buys paid data only within a daily limit the user picked', async () => {
    verdicts = [verdict('listBoards', { access: 'paid' })];
    // The tool alone is no leave to spend.
    held.granted = new Set([`${LIST}@c1$`]);
    const { update } = mount();
    send({ type: 'hello', scopes: [LIST] });
    expect(await screen.findByRole('region')).toHaveTextContent('This page asks to buy data from Draw with your credits, within a daily limit.');
    ask('r1');
    expect(await answered('r1')).toMatchObject({ ok: false, error: { code: 'scope' } });
    fireEvent.change(screen.getByRole('combobox', { name: 'Daily limit' }), { target: { value: '500' } });
    const allow = screen.getByRole('button', { name: 'Allow' });
    await waitFor(() => expect(allow).toBeEnabled());
    fireEvent.click(allow);
    expect(grant).toHaveBeenCalledWith([`${LIST}@c1$`, 'paid:500']);
    held.granted = new Set([`${LIST}@c1$`, 'paid:500']);
    update();
    send({ type: 'req', id: 'r2', method: 'mcp.call', params: { server: 'draw', tool: 'listBoards', arguments: {}, every: 7_200_000 } });
    expect(await answered('r2')).toMatchObject({ ok: true });
    expect(calls()[0][1]).toMatchObject({ page: 'pg', every_s: 7200 });
  });

  it('sends nothing for a read that waited offline while its leave was taken back', async () => {
    verdicts = [verdict('listBoards', { access: 'ask' })];
    held.granted = new Set([`${LIST}@c1!`]);
    const { update } = mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('1');
    await answered('1');
    const before = calls().length;
    onlineManager.setOnline(false);
    try {
      send({ type: 'req', id: '2', method: 'mcp.call', params: { server: 'draw', tool: 'listBoards', arguments: { n: 2 } } });
      await act(async () => { await new Promise((resolve) => setTimeout(resolve, 20)); });
      held.granted = new Set();
      update();
    } finally {
      await act(async () => { onlineManager.setOnline(true); });
    }
    expect(await answered('2')).toMatchObject({ ok: false, error: { code: 'scope' } });
    expect(calls()).toHaveLength(before);
  });

  it("answers a page by its own daily limit, not by another's that asks the same", async () => {
    const queryClient = new QueryClient();
    post.mockImplementation(async (url: string, body: { page?: string }) => {
      if (!url.endsWith('/call')) return { data: { tools: [verdict('listBoards', { access: 'paid' })] } };
      if (body.page === 'spent') throw { response: { status: 402, data: { detail: { code: 'limit', message: 'reached' } } } };
      return { data: { data: 'rows', as_of: '2027-01-02T00:00:00Z' } };
    });
    const read = (grantKey: string) => callPageTool(
      { scope: LIST as Scope, server: 'draw', tool: 'listBoards', args: { n: 1 }, every: null },
      { workspaceId: 'ws', grantKey, asked: [LIST as Scope], granted: () => new Set([`${LIST}@c1$`, 'paid:200']), queryClient },
    );
    const [spent, other] = await Promise.allSettled([read('spent'), read('other')]);
    expect(spent).toMatchObject({ status: 'rejected', reason: { code: 'limit' } });
    expect(other).toMatchObject({ status: 'fulfilled', value: { data: 'rows' } });
  });

  it('buys nothing until the Allow that lets it is saved', async () => {
    verdicts = [verdict('listBoards', { access: 'paid' })];
    held.granted = new Set([`${LIST}@c1$`, 'paid:200']);
    const { queryClient } = mount();
    let saved = () => {};
    const save = queryClient.getMutationCache().build(queryClient, { mutationKey: PREFERENCE_MUTATION_KEY, mutationFn: () => new Promise<void>((resolve) => { saved = resolve; }) });
    const saving = save.execute(undefined);
    send({ type: 'hello', scopes: [LIST] });
    ask('1');
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 20)); });
    expect(calls()).toHaveLength(0);
    await act(async () => { saved(); await saving; });
    expect((await answered('1')).ok).toBe(true);
  });

  it("keeps leave for a tool whose server's name holds what a scope cannot", () => {
    for (const name of ['find@all', 'find all', 'a,b', 'go!']) expect(isToolGrant(`mcp:notes/${name}@c1!`)).toBe(true);
    expect(isToolGrant('mcp:notes/find')).toBe(false);
  });

  it("reads the platform's own data without asking", async () => {
    verdicts = [verdict('listBoards', { access: 'open' })];
    mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('r1');
    expect(await answered('r1')).toMatchObject({ ok: true });
    expect(screen.queryByRole('region')).not.toBeInTheDocument();
  });

  it('calls nothing the user has not allowed, the page did not declare, or the server refuses', async () => {
    verdicts = [verdict('listBoards'), verdict('place', { access: 'refused', code: 'refused', reason: 'only from the chat' })];
    mount();
    send({ type: 'hello', scopes: [LIST, 'mcp:draw/place'] });
    ask('r1');
    expect((await answered('r1')).error?.code).toBe('scope');
    ask('r2', 'undeclared');
    expect((await answered('r2')).error?.code).toBe('scope');
    ask('r3', 'place');
    expect((await answered('r3')).error).toEqual({ code: 'refused', message: 'only from the chat' });
    expect(calls()).toEqual([]);
  });

  it('asks again when the name stands for another connector', async () => {
    held.granted = new Set([`${LIST}@c0`]);
    mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('r1');
    expect((await answered('r1')).error?.code).toBe('scope');
    expect(await screen.findByRole('region')).toBeInTheDocument();
  });

  it("passes on the server's reason", async () => {
    held.granted = new Set([`${LIST}@c1`]);
    answer = async () => {
      throw Object.assign(new Error('409'), {
        isAxiosError: true, response: { status: 409, data: { detail: { code: 'reauth', message: 'Draw needs to be reconnected' } } },
      });
    };
    mount();
    send({ type: 'hello', scopes: [LIST] });
    ask('r1');
    expect((await answered('r1')).error).toEqual({ code: 'reauth', message: 'Draw needs to be reconnected' });
  });

  it('reads none where the frame has no workspace', async () => {
    held.granted = new Set([`${LIST}@c1`]);
    mount(null);
    send({ type: 'hello', scopes: [LIST] });
    ask('r1');
    expect((await answered('r1')).error?.code).toBe('unavailable');
    expect(post).not.toHaveBeenCalled();
  });
});
