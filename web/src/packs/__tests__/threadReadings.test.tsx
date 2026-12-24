import { afterEach, describe, expect, it, vi } from 'vitest';
import { render } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';
import type { ThreadProviderProps } from '../slots/chatView';

/**
 * The thread's readings are one value base provides from every pack's: each
 * pack hands its own to base, which refuses a key it did not declare, and a
 * pack the server does not run asks for nothing and hands none.
 */

const quotes = vi.hoisted(() => ({ tiles: [] as boolean[], status: [] as boolean[] }));
vi.mock('@/lib/quotes/useQuoteTiles', () => ({
  useQuoteTiles: (refs: unknown[], active: boolean) => {
    quotes.tiles.push(active);
    return refs.map(() => ({ price: 100, pct: 1, ext: null, places: 2, currency: 'USD', line: [], live: false }));
  },
}));
vi.mock('@/lib/quotes/useMarketStatus', () => ({
  useMarketStatus: (active: boolean) => {
    quotes.status.push(active);
    return null;
  },
}));

/** A made-up pack's provider beside finance's, supplying a reading of its own and, if told to, one it never declared. */
function CrmProvider({ offered, Readings, children, stray }: ThreadProviderProps & { stray?: boolean }) {
  const value = offered ? { crmScore: 7, ...(stray ? { quotes: {} } : {}) } : {};
  return <Readings value={value as never}>{children}</Readings>;
}

function withCrm(stray = false) {
  vi.doMock('virtual:packs/chatView', async (importOriginal) => {
    const real = await importOriginal<{ default: { pack: string; part: object }[] }>();
    const Provider = (props: ThreadProviderProps) => <CrmProvider {...props} stray={stray} />;
    return { default: [...real.default, { pack: 'crm', part: { ThreadProvider: Provider, readings: ['crmScore'] } }] };
  });
}

afterEach(() => {
  vi.resetModules();
  vi.doUnmock('virtual:packs/chatView');
  quotes.tiles = [];
  quotes.status = [];
});

const CONTENTS = { watch: { symbols: ['AAPL'] } } as never;

/** What the thread's surfaces read, under every pack's provider, with the server answering `packs`. */
async function readings(packs: string[] | null): Promise<Record<string, unknown>> {
  const { PackThreadProviders } = await import('@/pages/ChatAgent/components/chatView/packProviders');
  const { useThreadReadings } = await import('@/pages/ChatAgent/components/chatView/threadReadings');
  const client = new QueryClient();
  if (packs) client.setQueryData(queryKeys.features.list(), { features: [], packs });
  const seen: Record<string, unknown>[] = [];
  function Probe({ onRead }: { onRead: (readings: Record<string, unknown>) => void }) {
    onRead(useThreadReadings() as Record<string, unknown>);
    return null;
  }
  const wrap = (children: ReactNode) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  render(wrap(<PackThreadProviders contents={CONTENTS} active><Probe onRead={(readings) => seen.push(readings)} /></PackThreadProviders>));
  return seen.at(-1) ?? {};
}

describe("the thread's readings", () => {
  it("are finance's quotes and wakeup price where the server runs finance", async () => {
    const read = await readings(['finance']);
    expect(Object.keys(read)).toEqual(['wakeupPrice', 'quotes']);
    expect((read.wakeupPrice as (symbol: string) => number | null)('AAPL')).toBe(100);
    expect(quotes.tiles).toContain(true);
  });

  it('are empty, with nothing asked, where the server runs no pack or has not said yet', async () => {
    for (const packs of [[], null]) {
      vi.resetModules();
      quotes.tiles = [];
      quotes.status = [];
      expect(await readings(packs)).toEqual({});
      expect(quotes.tiles.every((active) => !active)).toBe(true);
      expect(quotes.status.every((active) => !active)).toBe(true);
    }
  });

  it("join every pack's into one value, each pack's only while it is offered", async () => {
    withCrm();
    // The server runs every pack this build carries, so crm (listed beside finance here) is offered too.
    const read = await readings(['finance']);
    expect(Object.keys(read)).toEqual(['wakeupPrice', 'quotes', 'crmScore']);
    expect(read.crmScore).toBe(7);
    vi.resetModules();
    withCrm();
    expect(await readings([])).toEqual({});
  });

  it("refuse a reading a pack's provider supplies without declaring it", async () => {
    withCrm(true);
    vi.spyOn(console, 'error').mockImplementation(() => {});
    await expect(readings(['finance'])).rejects.toThrow('thread readings: crm supplies "quotes", which it does not declare');
  });

  it('refuse a key the pack did not declare', async () => {
    const { threadReadingsProvider } = await import('@/pages/ChatAgent/components/chatView/threadReadings');
    const Crm = threadReadingsProvider('crm', ['crmScore']);
    vi.spyOn(console, 'error').mockImplementation(() => {});
    expect(() => render(<Crm value={{ quotes: {} }}>{null}</Crm>)).toThrow('thread readings: crm supplies "quotes", which it does not declare');
  });
});
