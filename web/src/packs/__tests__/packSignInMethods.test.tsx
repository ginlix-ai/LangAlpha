import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { ApiError } from '@/api/client';
import { queryKeys } from '@/lib/queryKeys';

/**
 * The ways in packs add follow the packs the server runs, signed out too:
 * the features read where one is cached, else the server's public list,
 * asked once. Nothing shows while that is pending; where it fails (a server
 * older than it) the build's packs show. A method gets the page's button
 * class and a notice the page's error box. The suite's build carries one
 * pack, so its entry stands for every pack's.
 */

/** A pack this build carries. */
const BUILT = __PACKS__[0];

const h = vi.hoisted(() => ({ getPublicPacks: vi.fn() }));

vi.mock('@/api/features', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/features')>()),
  getPublicPacks: h.getPublicPacks,
}));
vi.mock('virtual:packs/signInMethods', () => ({
  default: [
    {
      pack: __PACKS__[0],
      part: {
        Method: ({ className }: { className: string }) => <button className={className}>built in</button>,
        Notice: ({ className }: { className: string }) => <p className={className}>built says</p>,
      },
    },
  ],
}));

import { PackSignInMethods, PackSignInNotices } from '@/pages/Login/PackSignInMethods';

function page(client = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
  const { container } = render(
    <QueryClientProvider client={client}>
      <div data-testid="page"><PackSignInNotices /><PackSignInMethods /></div>
    </QueryClientProvider>,
  );
  return () => [...container.querySelector('[data-testid="page"]')!.children].map((el) => `${el.className}: ${el.textContent}`);
}

afterEach(() => {
  h.getPublicPacks.mockReset();
});

describe('the sign-in methods of packs, signed out', () => {
  it('show each pack the server runs, once its public list answers', async () => {
    h.getPublicPacks.mockResolvedValue({ packs: [BUILT] });
    const shown = page();
    await waitFor(() => expect(shown()).toEqual(['login-page__error: built says', 'login-page__method-btn: built in']));
    expect(h.getPublicPacks).toHaveBeenCalledTimes(1);
  });

  it('show none of a pack the build carries but the server does not run', async () => {
    h.getPublicPacks.mockResolvedValue({ packs: [] });
    const shown = page();
    await waitFor(() => expect(h.getPublicPacks).toHaveBeenCalled());
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(shown()).toEqual([]);
  });

  it('show nothing while the list is pending', async () => {
    h.getPublicPacks.mockReturnValue(new Promise(() => {}));
    const shown = page();
    await waitFor(() => expect(h.getPublicPacks).toHaveBeenCalled());
    expect(shown()).toEqual([]);
  });

  it('show the build’s packs where the list fails, and ask a server without it once', async () => {
    h.getPublicPacks.mockRejectedValue(new ApiError('Not Found', 'ERR_BAD_REQUEST', {
      data: null, status: 404, statusText: 'Not Found', headers: {},
    } as never));
    const shown = page(new QueryClient());
    expect(await screen.findByText('built in')).toBeInTheDocument();
    expect(shown()).toEqual(['login-page__error: built says', 'login-page__method-btn: built in']);
    expect(h.getPublicPacks).toHaveBeenCalledTimes(1);
  });

  it('take a cached features read instead, and ask nothing', () => {
    const client = new QueryClient();
    client.setQueryData(queryKeys.features.list(), { features: [], packs: [] });
    expect(page(client)()).toEqual([]);
    client.setQueryData(queryKeys.features.list(), { features: [], packs: [BUILT, 'another'] });
    expect(page(client)()).toContain('login-page__method-btn: built in');
    expect(h.getPublicPacks).not.toHaveBeenCalled();
  });
});
