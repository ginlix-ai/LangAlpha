import { describe, expect, it, vi, beforeEach } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { QueryClient } from '@tanstack/react-query';
import { renderHookWithProviders } from '@/test/utils';

/**
 * A finance bundle's shell gates on a server that runs finance and on one that
 * runs none. The gate hook runs either way (hooks cannot be skipped), so what
 * keeps the second server from being asked for routes it lacks is the queries'
 * `enabled`, which waits for the features read to say.
 */

const sent = vi.hoisted(() => ({ urls: [] as string[], packs: null as string[] | null, answer: null as null | (() => void) }));

vi.mock('@/api/client', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/api/client')>();
  original.api.get = vi.fn(async (url: string) => {
    sent.urls.push(url);
    if (url === '/api/v1/features') {
      await new Promise<void>((resolve) => (sent.answer = resolve));
      return { data: { features: [], packs: sent.packs } };
    }
    if (url === '/api/v1/mcp/brokerages') return { data: { brokerages: [] } };
    if (url === '/api/v1/mcp/servers') return { data: { servers: [], max_servers: 50 } };
    if (url.startsWith('/api/v1/orders')) return { data: { items: [], next_cursor: null } };
    throw new Error(`unexpected request ${url}`);
  }) as never;
  return original;
});

import { useFeatures } from '@/hooks/useFeatures';
import { useShellGates } from '@/components/nav/useNavItems';

function client() {
  return new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
}

const PACK_REQUESTS = /^\/api\/v1\/(orders|mcp\/brokerages|mcp\/servers)/;

/** Mounts the shell's gates beside its features read, answers the read with `packs`, and lets every query settle. */
async function mountGates(packs: string[]) {
  sent.packs = packs;
  const { result } = renderHookWithProviders(
    () => {
      useFeatures();
      return useShellGates();
    },
    { queryClient: client() },
  );
  // Nothing of the pack's is asked while the server has not said what it runs.
  expect(sent.urls).toEqual(['/api/v1/features']);
  await act(async () => sent.answer?.());
  return result;
}

describe('a pack gate on a server that does not run its pack', () => {
  beforeEach(() => {
    sent.urls = [];
    sent.answer = null;
  });

  it('never asks for orders or brokerages where the server runs no pack', async () => {
    const result = await mountGates([]);
    await waitFor(() => expect(result.current).toEqual({}));
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
    expect(sent.urls.filter((url) => PACK_REQUESTS.test(url))).toEqual([]);
  });

  it('asks for both where the server runs finance', async () => {
    const result = await mountGates(['finance']);
    await waitFor(() => expect(result.current.finance?.orders).toBe(false));
    expect(sent.urls).toEqual(expect.arrayContaining(['/api/v1/mcp/brokerages', '/api/v1/mcp/servers']));
    expect(sent.urls.some((url) => url.startsWith('/api/v1/orders'))).toBe(true);
  });
});
