import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, screen, waitFor } from '@testing-library/react';
import { QueryClient } from '@tanstack/react-query';
import { renderHookWithProviders, renderWithProviders } from '@/test/utils';

/**
 * A finance bundle against a server that runs finance and one that runs none.
 * What base reads of finance (the brokerage registry) and what finance draws of
 * stored data (an order receipt, a filing, a price automation) ask finance's
 * routes only of the first; on the second they answer from what they hold.
 */

const sent = vi.hoisted(() => ({
  urls: [] as string[],
  packs: null as string[] | null,
  // The features read refuses, and the registry route is missing, as on a no-pack server.
  featuresFail: false,
  brokerages404: false,
  brokerages: [] as { name: string; label: string; url: string }[],
}));

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'local-dev-user' }) }));
vi.mock('@/api/client', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/api/client')>();
  original.api.get = vi.fn(async (url: string) => {
    sent.urls.push(url);
    if (url === '/api/v1/features') {
      if (sent.featuresFail) throw Object.assign(new Error('Request failed with status code 503'), { response: { status: 503 } });
      return { data: { features: [], packs: sent.packs } };
    }
    if (url === '/api/v1/mcp/brokerages') {
      if (sent.brokerages404) throw Object.assign(new Error('Request failed with status code 404'), { response: { status: 404 } });
      return { data: { brokerages: sent.brokerages } };
    }
    if (url.startsWith('/api/v1/orders/')) return { data: { attempt_id: 'a1', status: 'filled' } };
    if (url.startsWith('/api/v1/market-data/snapshots/')) return { data: { snapshots: [] } };
    throw new Error(`unexpected request ${url}`);
  }) as never;
  return original;
});

import { featuresQuery, useFeatures } from '@/hooks/useFeatures';
import { fetchBrokerages, useBrokerages } from '@/hooks/useMcpServers';
import { useOrderReceipt } from '@/packs/finance/chat/orders/useOrderReceipt';
import { useWatchedReadings } from '@/packs/finance/automations/useWatchedReadings';
import SecFilingViewer from '@/packs/finance/chat/SecFilingViewer';
import { useDirectToolVendor } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';
import { brokerageArt } from '@/lib/brandArt';
import type { Automation } from '@/types/automation';

const FINANCE_ROUTES = /^\/api\/v1\/(mcp\/brokerages|orders|market-data|sec-proxy)/;
const financeRequests = () => sent.urls.filter((url) => FINANCE_ROUTES.test(url));

function client() {
  return new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
}

/** A query client whose features read has answered with `packs`. */
async function answered(packs: string[]) {
  sent.packs = packs;
  const queryClient = client();
  await queryClient.fetchQuery(featuresQuery);
  return queryClient;
}

const RECEIPT = { order_receipt: { attempt_id: 'a1', vendor: 'moomoo', outcome: { status: 'submitted' } } };
const PRICE_AUTOMATION = {
  automation_id: 'p1',
  trigger_type: 'price',
  trigger_config: { symbol: 'AAPL', conditions: [{ type: 'price_above', value: 200 }] },
} as unknown as Automation;
const FILING = { type: 'sec_filing', symbol: 'AAPL', filing_type: '10-K', source_url: 'https://www.sec.gov/aapl-10k.htm' };
const EIGHT_K_URL = 'https://www.sec.gov/aapl-8k.htm';
const EIGHT_KS = {
  type: 'sec_filing',
  symbol: 'AAPL',
  filing_type: '8-K',
  days_range: 90,
  filings: [{ filing_date: '2026-11-01', items: ['2.02'], items_desc: ['Results'], source_url: EIGHT_K_URL }],
};
const MOOMOO = { name: 'moomoo', label: 'moomoo', url: 'https://mcp.moomoo.com/mcp' };

/** The 8-K's View link, or null where none is drawn. */
const viewLink = () => screen.queryByRole('link', { name: 'View' });

beforeEach(() => {
  sent.urls = [];
  sent.featuresFail = false;
  sent.brokerages404 = false;
  sent.brokerages = [];
});

describe('a server that runs no pack', () => {
  it('lists no brokerages, and a connect resolves its vendor, without asking', async () => {
    const queryClient = await answered([]);
    const { result } = renderHookWithProviders(() => useBrokerages(), { queryClient });
    await waitFor(() => expect(result.current.data).toEqual([]));
    expect(await fetchBrokerages(queryClient)).toEqual([]);
    expect(financeRequests()).toEqual([]);
  });

  it('draws a receipt and a price automation from what they hold', async () => {
    const queryClient = await answered([]);
    const receipt = renderHookWithProviders(() => useOrderReceipt(RECEIPT), { queryClient });
    expect(receipt.result.current?.status).toBe('submitted');
    const readings = renderHookWithProviders(() => useWatchedReadings([PRICE_AUTOMATION]), { queryClient });
    // Unquoted, as a stored price automation reads where nothing can quote it.
    expect(readings.result.current.get('p1')).toMatchObject({ settled: true, quoted: false, reading: null });
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
    expect(financeRequests()).toEqual([]);
  });

  it('draws a filing with its EDGAR link and no proxied document', async () => {
    const queryClient = await answered([]);
    renderWithProviders(<SecFilingViewer data={FILING} />, { queryClient });
    expect(screen.getByRole('link', { name: /EDGAR/ })).toHaveAttribute('href', FILING.source_url);
    expect(document.querySelector('iframe')).toBeNull();
    expect(document.querySelector('.term-panel-fill')).toBeNull();
  });

  it('links each 8-K to EDGAR itself', async () => {
    const queryClient = await answered([]);
    renderWithProviders(<SecFilingViewer data={EIGHT_KS} />, { queryClient });
    expect(viewLink()).toHaveAttribute('href', EIGHT_K_URL);
  });
});

describe('a server that runs finance', () => {
  it('asks for the brokerage registry', async () => {
    const queryClient = await answered(['finance']);
    const { result } = renderHookWithProviders(() => useBrokerages(), { queryClient });
    await waitFor(() => expect(result.current.data).toEqual([]));
    expect(financeRequests()).toEqual(['/api/v1/mcp/brokerages']);
  });

  it('reads the receipt’s ledger row and quotes the price automation', async () => {
    const queryClient = await answered(['finance']);
    renderHookWithProviders(() => useOrderReceipt(RECEIPT), { queryClient });
    renderHookWithProviders(() => useWatchedReadings([PRICE_AUTOMATION]), { queryClient });
    await waitFor(() => expect(financeRequests()).toEqual(expect.arrayContaining(['/api/v1/orders/a1'])));
    await waitFor(() => expect(financeRequests().some((url) => url.startsWith('/api/v1/market-data/snapshots/'))).toBe(true));
  });

  it('draws the filing through the proxy', async () => {
    const queryClient = await answered(['finance']);
    renderWithProviders(<SecFilingViewer data={FILING} />, { queryClient });
    expect(document.querySelector('iframe')?.getAttribute('src')).toContain('/api/v1/sec-proxy/document?url=');
  });

  it('links each 8-K through the proxy', async () => {
    const queryClient = await answered(['finance']);
    renderWithProviders(<SecFilingViewer data={EIGHT_KS} />, { queryClient });
    expect(viewLink()?.getAttribute('href')).toContain(`/api/v1/sec-proxy/document?url=${encodeURIComponent(EIGHT_K_URL)}`);
  });
});

describe('a page with no features read, such as a shared thread', () => {
  it('names a stored tool row’s broker and draws its mark', async () => {
    sent.brokerages = [MOOMOO];
    const { result } = renderHookWithProviders(() => useDirectToolVendor('moomoo'), { queryClient: client() });
    await waitFor(() => expect(result.current).toEqual({ name: 'moomoo', label: 'moomoo' }));
    expect(brokerageArt(result.current)?.src).toContain('/api/v1/mcp/brokerages/moomoo/icon');
  });

  it('links an 8-K through the proxy at once', () => {
    renderWithProviders(<SecFilingViewer data={EIGHT_KS} />, { queryClient: client() });
    expect(viewLink()?.getAttribute('href')).toContain('/api/v1/sec-proxy/document?url=');
  });
});

describe('a features read that fails', () => {
  it('falls back to the build’s packs, and reads the list again once the server says it runs none', async () => {
    sent.featuresFail = true;
    sent.brokerages404 = true;
    sent.packs = [];
    const queryClient = client();
    const { result } = renderHookWithProviders(
      () => {
        useFeatures();
        // Read in render, as a surface reads them, so the query reports each change.
        const { data, error } = useBrokerages();
        return { data, error };
      },
      { queryClient },
    );
    await waitFor(() => expect(result.current.error).toBeTruthy());
    expect(financeRequests()).toEqual(['/api/v1/mcp/brokerages']);
    sent.featuresFail = false;
    await act(() => queryClient.refetchQueries({ queryKey: featuresQuery.queryKey }));
    await waitFor(() => expect(result.current.data).toEqual([]));
    expect(financeRequests()).toEqual(['/api/v1/mcp/brokerages']);
  });
});

describe('while the server has not said', () => {
  it('asks nothing of finance’s, and a connect waits for its answer', async () => {
    sent.packs = [];
    const queryClient = client();
    const { result } = renderHookWithProviders(
      () => {
        useFeatures();
        return useBrokerages();
      },
      { queryClient },
    );
    expect(result.current.isPending).toBe(true);
    expect(await fetchBrokerages(queryClient)).toEqual([]);
    expect(financeRequests()).toEqual([]);
  });

  it('draws no 8-K link and no filing frame until it has', () => {
    sent.packs = [];
    const queryClient = client();
    // A read in flight, as the app shell holds one from its first render.
    void queryClient.prefetchQuery({ ...featuresQuery, queryFn: () => new Promise<never>(() => {}) });
    renderWithProviders(<SecFilingViewer data={EIGHT_KS} />, { queryClient });
    expect(viewLink()).toBeNull();
    renderWithProviders(<SecFilingViewer data={FILING} />, { queryClient });
    expect(document.querySelector('iframe')).toBeNull();
    expect(document.querySelector('.term-panel-fill')).toBeNull();
  });
});
