import { useEffect } from 'react';
import { act, render, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { BridgePart, StreamPumpProps } from '../slots/bridge';
import type { BridgeProtocolPart } from '../slots/bridgeProtocol';
import type { PackEntry } from '../types';

/**
 * A build that carries no pack: the app bridge has base's `threads` scope and
 * `threads.recent` alone. A page asking for a scope, a method, a stream or a
 * place to open that this build lacks is answered as one nobody has ever had
 * is, the consent bar offers only what the build has, and a grant stored by a
 * build that had more is read and written back as it was.
 *
 * Last, a made-up scope and its methods reach a page through the slots alone.
 */

const slots = vi.hoisted(() => ({
  protocol: [] as PackEntry<BridgeProtocolPart>[],
  bridge: [] as PackEntry<BridgePart>[],
}));
const mocks = vi.hoisted(() => ({
  navigate: vi.fn(),
  server: { other_preference: {} as Record<string, unknown> },
  updates: [] as Record<string, unknown>[],
}));

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/bridgeProtocol', () => ({ default: slots.protocol }));
vi.mock('virtual:packs/bridge', () => ({ default: slots.bridge }));
vi.mock('react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('react-router')>()),
  useNavigate: () => mocks.navigate,
}));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/api/user', () => ({
  getPreferences: () => Promise.resolve(structuredClone(mocks.server)),
  updatePreferences: (patch: { other_preference: Record<string, unknown> }) => {
    mocks.updates.push(patch.other_preference);
    mocks.server = { other_preference: { ...mocks.server.other_preference, ...patch.other_preference } };
    return Promise.resolve(structuredClone(mocks.server));
  },
  clearPreferences: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getRecentThreads: vi.fn(async () => ({ threads: [{ thread_id: 't1', title: 'Rates', workspace_id: 'w1', updated_at: null }] })),
}));

const PAGE = `${window.location.origin}/api/v1/files/app.html`;
let frame: HTMLIFrameElement;
let posted: Record<string, unknown>[];

async function mount(grantKey: string | null) {
  const { AppBridge } = await import('@/lib/appBridge/AppBridge');
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <QueryClientProvider client={queryClient}>
      <AppBridge frameRef={{ current: frame }} src={PAGE} sandbox="allow-scripts" grantKey={grantKey} />
    </QueryClientProvider>,
  );
  await act(async () => {});
  return view;
}

function send(data: Record<string, unknown>) {
  act(() => {
    window.dispatchEvent(new MessageEvent('message', { data: { la: 1, ...data }, origin: 'null', source: frame.contentWindow }));
  });
}

const sent = (type: string) => posted.filter((m) => m.type === type);
const answer = (id: string) => posted.find((m) => m.type === 'res' && m.id === id);

beforeEach(() => {
  frame = document.createElement('iframe');
  frame.tabIndex = 0;
  document.body.appendChild(frame);
  posted = [];
  frame.contentWindow!.postMessage = ((msg: Record<string, unknown>) => { posted.push(msg); }) as Window['postMessage'];
  mocks.navigate.mockReset();
  mocks.server = { other_preference: {} };
  mocks.updates = [];
});

afterEach(() => {
  frame.remove();
  Reflect.deleteProperty(navigator, 'userActivation');
});

describe('the app bridge with no pack', () => {
  it("has base's scope and method alone", async () => {
    const { ASK_FIRST, SCOPES } = await import('@/lib/appBridge/protocol');
    const { METHODS } = await import('@/lib/appBridge/methods');
    expect(SCOPES).toEqual(['threads']);
    expect([...ASK_FIRST]).toEqual(['threads']);
    expect(Object.keys(METHODS)).toEqual(['threads.recent']);
  });

  it('answers a scope, a method or a stream it lacks as one nobody has', async () => {
    await mount(null);
    send({ type: 'hello', scopes: ['quotes', 'zz_never', 'threads'] });
    expect(sent('welcome')[0]).toMatchObject({ scopes: [], pending: ['threads'] });
    send({ type: 'req', id: 'q', method: 'quotes.get', params: { symbols: ['AAPL'] } });
    send({ type: 'sub', id: 's', method: 'quotes.stream', params: { symbols: ['AAPL'] } });
    send({ type: 'req', id: 'z', method: 'zz.never', params: {} });
    await waitFor(() => expect(sent('res')).toHaveLength(3));
    expect(answer('q')).toMatchObject({ ok: false, error: { code: 'bad_request', message: 'Unknown method quotes.get' } });
    expect(answer('s')).toMatchObject({ ok: false, error: { code: 'bad_request', message: 'Unknown method quotes.stream' } });
    expect(answer('z')).toMatchObject({ ok: false, error: { code: 'bad_request', message: 'Unknown method zz.never' } });
    expect(sent('evt')).toEqual([]);
  });

  it('opens a thread and nothing it has no place for', async () => {
    const { parseAppMessage } = await import('@/lib/appBridge/protocol');
    expect(parseAppMessage({ la: 1, type: 'open', target: { symbol: 'AAPL' } })).toBeNull();
    await mount(null);
    send({ type: 'hello', scopes: [] });
    Object.defineProperty(navigator, 'userActivation', { value: { isActive: true }, configurable: true });
    act(() => { frame.focus(); });
    send({ type: 'open', target: { symbol: 'AAPL' } });
    expect(mocks.navigate).not.toHaveBeenCalled();
    send({ type: 'open', target: { symbol: 'AAPL', thread: 't1' } });
    expect(mocks.navigate).toHaveBeenCalledWith('/chat/t/t1', { state: undefined });
  });

  it('offers only the scopes it has, and keeps a stored grant of one it lacks', async () => {
    mocks.server = { other_preference: { app_scopes: { app: ['portfolio'], other: ['quotes'] } } };
    const view = await mount('app');
    send({ type: 'hello', scopes: ['portfolio', 'threads'] });
    await waitFor(() => expect(view.getByRole('region').textContent).toContain('This app asks to read your recent threads.'));
    expect(sent('welcome')[0]).toMatchObject({ scopes: [], pending: ['threads'] });
    const allow = view.getByRole('button', { name: 'Allow' });
    await waitFor(() => expect(allow).toBeEnabled());
    act(() => { allow.click(); });
    await waitFor(() => expect(mocks.updates).toHaveLength(1));
    expect(mocks.updates[0].app_scopes).toEqual({ app: ['portfolio', 'threads'], other: ['quotes'] });
    await waitFor(() => expect(sent('grant')).toEqual([expect.objectContaining({ scopes: ['threads'] })]));
    send({ type: 'req', id: 't', method: 'threads.recent', params: {} });
    await waitFor(() => expect(answer('t')).toMatchObject({
      ok: true, data: [{ id: 't1', title: 'Rates', workspaceId: 'w1', updatedAt: null }],
    }));
  });
});

describe('a pack that adds a scope through the slots alone', () => {
  it('has its scope granted, and its read and stream called and answered', async () => {
    const readings = vi.fn(async (params: Record<string, unknown>) => ({ gauge: params.gauge, level: 3 }));
    function GaugePump({ subs, onEvent }: StreamPumpProps<{ gauge: string }>) {
      useEffect(() => {
        for (const [id, { gauge }] of subs) onEvent(id, { gauge, level: 4 });
      }, [subs, onEvent]);
      return null;
    }
    slots.protocol.push({
      pack: 'gauges',
      part: {
        scopes: [{ scope: 'gauges', askFirst: false, labelKey: 'gauges.scope', place: { before: 'threads' } }],
        opens: [{ kind: 'gauge', path: (target) => (typeof target.gauge === 'string' ? `/gauges/${target.gauge}` : null) }],
      },
    });
    const { stream } = await import('@/lib/appBridge/entries');
    slots.bridge.push({
      pack: 'gauges',
      part: {
        methods: {
          'gauges.read': { scope: 'gauges', kind: 'read', run: (params) => readings(params) },
          'gauges.watch': stream({
            scope: 'gauges',
            parse: (params) => ({ gauge: String(params.gauge) }),
            first: async (args) => [args],
            Pump: GaugePump,
          }),
        },
      },
    });
    vi.resetModules();
    try {
      const { SCOPES } = await import('@/lib/appBridge/protocol');
      expect(SCOPES).toEqual(['gauges', 'threads']);
      await mount(null);
      send({ type: 'hello', scopes: ['gauges'] });
      expect(sent('welcome')[0]).toMatchObject({ scopes: ['gauges'], pending: [] });
      send({ type: 'req', id: 'r', method: 'gauges.read', params: { gauge: 'g1' } });
      await waitFor(() => expect(answer('r')).toMatchObject({ ok: true, data: { gauge: 'g1', level: 3 } }));
      send({ type: 'sub', id: 'w', method: 'gauges.watch', params: { gauge: 'g2' } });
      await waitFor(() => expect(answer('w')).toMatchObject({ ok: true, data: [{ gauge: 'g2' }] }));
      await waitFor(() => expect(sent('evt')).toEqual([expect.objectContaining({ id: 'w', data: { gauge: 'g2', level: 4 } })]));
      Object.defineProperty(navigator, 'userActivation', { value: { isActive: true }, configurable: true });
      act(() => { frame.focus(); });
      send({ type: 'open', target: { gauge: 'g1' } });
      expect(mocks.navigate).toHaveBeenCalledWith('/gauges/g1');
    } finally {
      slots.protocol.length = 0;
      slots.bridge.length = 0;
      vi.resetModules();
    }
  });
});
