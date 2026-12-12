import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Routes } from 'react-router';
import { QueryClient, QueryClientProvider, onlineManager } from '@tanstack/react-query';
import { useEffect } from 'react';
import { api } from '@/api/client';
import { PUBLIC_PACKS_TIMEOUT_MS } from '@/api/features';
import { usePublicServerPacks } from '@/hooks/useServerPacks';
import { queryKeys } from '@/lib/queryKeys';
import type { OfferedPacks } from '@/packs/offered';

/**
 * The real `usePublicServerPacks` under a pack's public page and sign-in
 * method. Once the tab has an answer, a read leaving the cache (the public
 * one, the features read that stood in for it, a sign-out's clear) is asked
 * again behind the last answer: nothing goes back to pending and the page is
 * not mounted again, so what the visitor typed stays. A read that never
 * settles, offline or hung, fails in bounded time to the build's packs.
 */

const BUILT = __PACKS__[0];
const probe = vi.hoisted(() => ({ mounts: 0, seen: [] as (OfferedPacks | undefined)[] }));

vi.mock('virtual:packs/shell', async () => {
  const { useEffect } = await import('react');
  function Page() {
    useEffect(() => {
      probe.mounts += 1;
    }, []);
    return <input aria-label="note" />;
  }
  return {
    default: [{ pack: __PACKS__[0], part: { publicPages: [{ path: '/pub-page', load: async () => ({ default: Page }) }] } }],
    usePackGates: () => ({}),
  };
});
vi.mock('virtual:packs/signInMethods', () => ({
  default: [{ pack: __PACKS__[0], part: { Method: ({ className }: { className: string }) => <button className={className}>pack way in</button> } }],
}));

import { usePackPublicRoutes } from '@/pages/PackPublicPages';
import { PackSignInMethods } from '@/pages/Login/PackSignInMethods';

function Probe() {
  const offered = usePublicServerPacks(true);
  useEffect(() => {
    probe.seen.push(offered);
  }, [offered]);
  return null;
}

function Page() {
  return (
    <>
      <Probe />
      <PackSignInMethods />
      <Routes>{usePackPublicRoutes()}</Routes>
    </>
  );
}

function mount(client: QueryClient) {
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/pub-page']}><Page /></MemoryRouter>
    </QueryClientProvider>,
  );
}

const answers = (packs: string[]) => ({ data: { packs }, status: 200, statusText: 'OK', headers: {} });
const PUBLIC_URL = '/api/v1/public/packs';

/** The public read answers once with `packs`, then hangs. */
function serverRuns(packs: string[]) {
  return vi.spyOn(api, 'get').mockResolvedValueOnce(answers(packs)).mockReturnValue(new Promise(() => {}));
}

/** Whether the hook ever went back to pending after its first answer. */
function wentBackToPending(): boolean {
  const first = probe.seen.findIndex((offered) => offered !== undefined);
  return first === -1 || probe.seen.slice(first).some((offered) => offered === undefined);
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  onlineManager.setOnline(true);
  probe.mounts = 0;
  probe.seen = [];
});

describe('the public packs read, once answered', () => {
  it('stands while the public read leaves the cache and is asked again', async () => {
    const get = serverRuns([BUILT]);
    const client = new QueryClient();
    mount(client);
    await userEvent.type(await screen.findByLabelText('note'), 'half a thought');
    expect(get).toHaveBeenCalledTimes(1);

    act(() => client.removeQueries({ queryKey: queryKeys.packs.public() }));
    await waitFor(() => expect(get).toHaveBeenCalledTimes(2));
    expect(get).toHaveBeenLastCalledWith(PUBLIC_URL, expect.anything());
    expect(screen.getByLabelText('note')).toHaveValue('half a thought');
    expect(screen.getByRole('button', { name: 'pack way in' })).toBeInTheDocument();
    expect(probe.mounts).toBe(1);
    expect(wentBackToPending()).toBe(false);
  });

  it('stands while the features read that answered leaves the cache, and asks the public read', async () => {
    const get = vi.spyOn(api, 'get').mockReturnValue(new Promise(() => {}));
    const client = new QueryClient();
    client.setQueryData(queryKeys.features.list(), { features: [], packs: [BUILT] });
    mount(client);
    await userEvent.type(await screen.findByLabelText('note'), 'kept');
    expect(get).not.toHaveBeenCalled();

    act(() => client.removeQueries({ queryKey: queryKeys.features.list() }));
    await waitFor(() => expect(get).toHaveBeenCalledWith(PUBLIC_URL, expect.anything()));
    expect(screen.getByLabelText('note')).toHaveValue('kept');
    expect(screen.getByRole('button', { name: 'pack way in' })).toBeInTheDocument();
    expect(probe.mounts).toBe(1);
    expect(wentBackToPending()).toBe(false);
  });

  it('stands through a sign-out’s clear, for a consumer mounted after it too', async () => {
    const get = serverRuns([BUILT]);
    const client = new QueryClient();
    mount(client);
    await screen.findByLabelText('note');

    act(() => client.clear());
    await waitFor(() => expect(get).toHaveBeenCalledTimes(2));
    expect(wentBackToPending()).toBe(false);
    render(
      <QueryClientProvider client={client}>
        <MemoryRouter><div data-testid="fresh"><PackSignInMethods /></div></MemoryRouter>
      </QueryClientProvider>,
    );
    expect(screen.getByTestId('fresh').textContent).toBe('pack way in');
    expect(probe.mounts).toBe(1);
  });

  it('is never collected, and never asked again, while nothing observes it', async () => {
    const get = serverRuns([BUILT]);
    const client = new QueryClient();
    mount(client);
    await screen.findByLabelText('note');
    expect(client.getQueryCache().find({ queryKey: queryKeys.packs.public() })?.gcTime).toBe(Infinity);
    expect(get).toHaveBeenCalledTimes(1);
  });
});

describe('the public packs read, cleared before it answers', () => {
  it('is asked again, so the page and the sign-in method still come', async () => {
    const get = vi.spyOn(api, 'get')
      .mockReturnValueOnce(new Promise(() => {}))
      .mockResolvedValue(answers([BUILT]));
    const client = new QueryClient();
    mount(client);
    await waitFor(() => expect(get).toHaveBeenCalledTimes(1));
    expect(screen.queryByLabelText('note')).toBeNull();

    // A signed-out auth start wipes the cache while the first read is out.
    act(() => client.clear());
    expect(await screen.findByLabelText('note')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'pack way in' })).toBeInTheDocument();
    expect(get).toHaveBeenCalledTimes(2);
    expect(probe.mounts).toBe(1);
  });
});

describe('a public read that never settles', () => {
  it('fails offline and hung within its bound, to the build’s packs', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: false });
    onlineManager.setOnline(false);
    const get = vi.spyOn(api, 'get').mockReturnValue(new Promise(() => {}));
    mount(new QueryClient());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(get).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole('button', { name: 'pack way in' })).toBeNull();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(PUBLIC_PACKS_TIMEOUT_MS);
    });
    expect(screen.getByRole('button', { name: 'pack way in' })).toBeInTheDocument();
    expect(get).toHaveBeenCalledTimes(1);
  });
});
