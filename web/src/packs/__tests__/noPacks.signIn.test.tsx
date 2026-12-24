import { describe, it, expect, vi } from 'vitest';
import { render, renderHook, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';

/**
 * A build whose packs add no way in and no page of their own: the sign-in
 * page lists base's methods alone, in base's order, with no notice above
 * them, the app routes no public page, and neither asks the server which
 * packs it runs.
 */

const h = vi.hoisted(() => ({ getPublicPacks: vi.fn() }));

vi.mock('virtual:packs/signInMethods', () => ({ default: [] }));
vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('@/api/features', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/features')>()),
  getPublicPacks: h.getPublicPacks,
}));
vi.mock('@/pages/Login/MarketScanlines', () => ({ default: () => null }));
vi.mock('@/pages/Login/EdgeGrain', () => ({ default: () => null }));
vi.mock('@/contexts/AuthContext', () => ({
  useAuth: () => ({
    loginWithEmail: vi.fn(),
    signupWithEmail: vi.fn(),
    loginWithProvider: vi.fn(),
    sendMagicLink: vi.fn(),
    sendPasswordReset: vi.fn(),
    resendConfirmation: vi.fn(),
  }),
}));

import LoginPage from '@/pages/Login/LoginPage';
import { usePackPublicRoutes } from '@/pages/PackPublicPages';

function Providers({ children }: { children: ReactNode }) {
  return <QueryClientProvider client={new QueryClient()}><MemoryRouter initialEntries={['/app?reason=declined']}>{children}</MemoryRouter></QueryClientProvider>;
}

describe('a build with no pack', () => {
  it('lists base’s sign-in methods only, and no notice', async () => {
    const { container } = render(<LoginPage />, { wrapper: Providers });
    await screen.findByRole('button', { name: 'Continue with Google' });
    const stack = container.querySelector('.login-page__method-stack');
    expect([...(stack?.children ?? [])].map((el) => el.textContent)).toEqual([
      'Continue with email',
      'Continue with Google',
      'Continue with GitHub',
      'Email me a sign-in link',
    ]);
    expect(container.querySelector('.login-page__error')).toBeNull();
    expect(h.getPublicPacks).not.toHaveBeenCalled();
  });

  it('routes no public page', () => {
    expect(renderHook(() => usePackPublicRoutes(), { wrapper: Providers }).result.current).toEqual([]);
    expect(h.getPublicPacks).not.toHaveBeenCalled();
  });
});
