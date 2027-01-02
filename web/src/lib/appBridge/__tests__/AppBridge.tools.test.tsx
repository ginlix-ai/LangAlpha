import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AppBridge } from '../AppBridge';
import type { ToolVerdict } from '../pageTools';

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
  ({ server: 'draw', tool, access: 'read', connector: 'c1', label: 'Draw', reason: null, code: null, ...over });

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
  return { update: () => view.rerender(ui()) };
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
