import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { APP_ENTRY_PATH } from '@/config/hostMode';

/**
 * A pack's public page in the app, signed out: routed ahead of the sign-in
 * gate where the server runs the pack, held on the loader (not sent to the
 * sign-in page) until the server has said, and an address like any other,
 * which goes to the sign-in page, where it does not run the pack.
 */

const h = vi.hoisted(() => ({ getPublicPacks: vi.fn() }));

vi.mock('virtual:packs/shell', () => ({
  default: [{
    pack: __PACKS__[0],
    part: { publicPages: [{ path: '/pub-page', load: async () => ({ default: () => <p>the pack’s public page</p> }) }] },
  }],
  usePackGates: () => ({}),
}));
vi.mock('@/api/features', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/features')>()),
  getPublicPacks: h.getPublicPacks,
}));
vi.mock('@/contexts/AuthContext', () => ({
  useAuth: () => ({ isLoggedIn: false, isInitialized: true, userId: null }),
}));
vi.mock('@/pages/Login/LoginPage', () => ({ default: () => <p>the sign-in page</p> }));
vi.mock('@/components/PageLoading/PageLoading', () => ({ default: () => <p>loading</p> }));

import App from '@/App';

function Where() {
  return <i data-testid="where">{useLocation().pathname}</i>;
}

function renderAt(path: string) {
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={[path]}>
        <App />
        <Where />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  h.getPublicPacks.mockReset();
});

describe('a pack’s public page, signed out', () => {
  it('renders outside the sign-in gate where the server runs the pack', async () => {
    h.getPublicPacks.mockResolvedValue({ packs: [__PACKS__[0]] });
    renderAt('/pub-page');
    expect(await screen.findByText('the pack’s public page')).toBeInTheDocument();
    expect(screen.getByTestId('where').textContent).toBe('/pub-page');
  });

  it('holds its address on the loader until the server has said', async () => {
    h.getPublicPacks.mockReturnValue(new Promise(() => {}));
    renderAt('/pub-page');
    await waitFor(() => expect(h.getPublicPacks).toHaveBeenCalled());
    expect(screen.getByText('loading')).toBeInTheDocument();
    expect(screen.getByTestId('where').textContent).toBe('/pub-page');
  });

  it('goes to the sign-in page where the server does not run the pack', async () => {
    h.getPublicPacks.mockResolvedValue({ packs: [] });
    renderAt('/pub-page');
    expect(await screen.findByText('the sign-in page')).toBeInTheDocument();
    expect(screen.getByTestId('where').textContent).toBe(APP_ENTRY_PATH);
  });
});
