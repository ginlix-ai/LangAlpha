import { act, render, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { queryKeys } from '@/lib/queryKeys';
import { AppBridge } from '../AppBridge';
import { parseAppMessage } from '../protocol';
import { offeredPacks } from '@/packs/offered';

/**
 * A finance bundle's bridge against what the server runs: a pack's scopes,
 * streams and open targets are the page's only while the server runs the
 * pack, including when it stops running it under an open page.
 */

const navigate = vi.fn();
const socket = { subscribe: vi.fn(), unsubscribe: vi.fn() };

vi.mock('react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('react-router')>()),
  useNavigate: () => navigate,
}));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../useAppScopes', () => ({ useAppScopes: () => ({ granted: new Set<string>(), grant: vi.fn() }) }));
vi.mock('@/pages/MarketView/hooks/useMarketDataWS', () => ({ default: () => socket }));
vi.mock('@/lib/quotes', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/quotes')>()),
  useQuotes: () => ({ quotes: {} }),
}));
// The real lookup, with the offered packs it is given; only the stream's first read is stubbed.
vi.mock('../methods', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../methods')>();
  return {
    ...actual,
    methodEntry: (name: string, offered?: Parameters<typeof actual.methodEntry>[1]) => {
      const entry = actual.methodEntry(name, offered);
      return entry?.kind === 'stream' ? { ...entry, first: async () => [] } : entry;
    },
  };
});

const PAGE = `${window.location.origin}/api/v1/files/page.html`;

let frame: HTMLIFrameElement;
let posted: ReturnType<typeof vi.fn>;

function mount(packs: string[]) {
  const queryClient = new QueryClient();
  queryClient.setQueryData(queryKeys.features.list(), { features: [], packs });
  render(
    <QueryClientProvider client={queryClient}>
      <AppBridge frameRef={{ current: frame }} src={PAGE} sandbox="allow-scripts" grantKey={null} />
    </QueryClientProvider>,
  );
  return queryClient;
}

function send(data: Record<string, unknown>) {
  act(() => {
    window.dispatchEvent(new MessageEvent('message', { data: { la: 1, ...data }, origin: 'null', source: frame.contentWindow }));
  });
}

const sent = (type: string) => posted.mock.calls.map(([msg]) => msg as Record<string, unknown>).filter((m) => m.type === type);

beforeEach(() => {
  frame = document.createElement('iframe');
  document.body.appendChild(frame);
  posted = vi.fn();
  frame.contentWindow!.postMessage = posted as unknown as Window['postMessage'];
  vi.clearAllMocks();
});

afterEach(() => {
  frame.remove();
  Reflect.deleteProperty(navigator, 'userActivation');
});

describe('AppBridge: a pack the server stops running', () => {
  it("takes back the pack's scopes and ends its streams", async () => {
    const queryClient = mount(['finance']);
    send({ type: 'hello', scopes: ['quotes'] });
    expect(sent('welcome')[0]).toMatchObject({ scopes: ['quotes'] });
    send({ type: 'sub', id: 's1', method: 'quotes.stream', params: { symbols: ['AAPL'] } });
    await waitFor(() => expect(sent('res')).toEqual([expect.objectContaining({ id: 's1', ok: true })]));
    expect(socket.subscribe).toHaveBeenCalledWith(['AAPL']);

    act(() => queryClient.setQueryData(queryKeys.features.list(), { features: [], packs: [] }));
    await waitFor(() => expect(sent('grant')).toEqual([expect.objectContaining({ scopes: [] })]));
    expect(socket.unsubscribe).toHaveBeenCalledWith(['AAPL']);
    send({ type: 'sub', id: 's2', method: 'quotes.stream', params: { symbols: ['AAPL'] } });
    await waitFor(() => expect(sent('res').find((r) => r.id === 's2')).toMatchObject({ ok: false, error: { code: 'bad_request' } }));
  });

  it("opens a pack's target only while the server runs the pack", () => {
    Object.defineProperty(navigator, 'userActivation', { value: { isActive: true }, configurable: true });
    const queryClient = mount([]);
    send({ type: 'hello', scopes: [] });
    frame.focus();
    send({ type: 'open', target: { symbol: 'AAPL' } });
    expect(navigate).not.toHaveBeenCalled();
    act(() => queryClient.setQueryData(queryKeys.features.list(), { features: [], packs: ['finance'] }));
    send({ type: 'open', target: { symbol: 'AAPL' } });
    expect(navigate).toHaveBeenCalledTimes(1);
  });
});

describe('parseAppMessage', () => {
  it('reads a pack target as unknown where the pack is not offered, like a target nothing reads', () => {
    const open = { la: 1, type: 'open', target: { symbol: 'aapl' } };
    expect(parseAppMessage(open)).toMatchObject({ type: 'open', target: { kind: 'symbol' } });
    expect(parseAppMessage(open, offeredPacks([]))).toBeNull();
    expect(parseAppMessage({ la: 1, type: 'open', target: { nothing: 1 } })).toBeNull();
  });
});
