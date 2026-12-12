import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router';
import i18n from '@/i18n';
import type { OfferedPacks } from '@/packs/offered';
import copy from '../locales/example/en-US.json';
import mainCopy from '../locales/+translation/en-US.json';

/**
 * The sample's way in and its public page, in a build that carries the
 * sample alone: the sign-in page lists its method after base's email button
 * and puts its notice above them, and the app routes its page outside the
 * sign-in gate, each only while the server runs the pack, and neither before
 * the server has said: the method stays out and the page's address is held.
 * A page under a segment the app already takes is refused as the routes load.
 */

/** The packs the server runs, as the base reads them signed out; null while that read is pending. */
const offered = vi.hoisted(() => ({ names: [] as string[] | null }));

vi.mock('virtual:packs/signInMethods', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/signInMethods')).default }],
}));
vi.mock('virtual:packs/shell', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/shell')).default }],
  // What the plugin generates for a pack with no `useGates`.
  usePackGates: () => ({ example: undefined }),
}));
vi.mock('@/hooks/useServerPacks', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useServerPacks')>()),
  usePublicServerPacks: (): OfferedPacks | undefined => {
    const names = offered.names;
    return names === null ? undefined : { has: (pack: string) => names.includes(pack) };
  },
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
import { claimPublicPaths } from '@/packs/publicPaths';
import { PackClash } from '@/packs/types';

beforeAll(() => {
  // The suite loads finance's copy; the sample's is added here.
  i18n.addResourceBundle('en-US', 'example', copy, true, true);
  i18n.addResourceBundle('en-US', 'translation', mainCopy, true, false);
});

afterEach(() => {
  offered.names = [];
});

function signInPage(at = '/app') {
  const { container } = render(
    <MemoryRouter initialEntries={[at]}>
      <LoginPage />
    </MemoryRouter>,
  );
  return {
    methods: () => [...(container.querySelector('.login-page__method-stack')?.children ?? [])].map((el) => el.textContent),
    notices: () => [...container.querySelectorAll('.login-page__error')].map((el) => el.textContent),
  };
}

describe('the sample’s sign-in method', () => {
  it('follows base’s email button while the server runs the pack, leaving for the pack’s page', async () => {
    offered.names = ['example'];
    const page = signInPage();
    await screen.findByRole('button', { name: 'Continue with Google' });
    expect(page.methods()).toEqual([
      'Continue with email',
      'Continue with the example sign-in',
      'Continue with Google',
      'Continue with GitHub',
      'Email me a sign-in link',
    ]);
    expect(screen.getByRole('link', { name: 'Continue with the example sign-in' })).toHaveAttribute('href', '/example-sign-in');
    expect(page.notices()).toEqual([]);
  });

  it('says why the sign-in came back, for the one reason it knows', async () => {
    offered.names = ['example'];
    const page = signInPage('/app?example_sign_in=declined');
    await screen.findByRole('button', { name: 'Continue with Google' });
    expect(page.notices()).toEqual(['The example sign-in signs no one in. Choose another way to sign in.']);
  });

  it('says nothing for a reason it does not know', async () => {
    offered.names = ['example'];
    const page = signInPage('/app?example_sign_in=<b>anything</b>');
    await screen.findByRole('button', { name: 'Continue with Google' });
    expect(page.notices()).toEqual([]);
  });

  it('is absent, notice and all, until the server has said which packs it runs', async () => {
    offered.names = null;
    const page = signInPage('/app?example_sign_in=declined');
    await screen.findByRole('button', { name: 'Continue with Google' });
    expect(page.methods()).toEqual(['Continue with email', 'Continue with Google', 'Continue with GitHub', 'Email me a sign-in link']);
    expect(page.notices()).toEqual([]);
  });

  it('is absent, notice and all, where the server does not run the pack', async () => {
    const page = signInPage('/app?example_sign_in=declined');
    await screen.findByRole('button', { name: 'Continue with Google' });
    expect(page.methods()).toEqual(['Continue with email', 'Continue with Google', 'Continue with GitHub', 'Email me a sign-in link']);
    expect(page.notices()).toEqual([]);
  });
});

function PublicRoutes() {
  return (
    <Routes>
      {usePackPublicRoutes()}
      <Route path="/*" element={<p>the app shell or the sign-in page</p>} />
    </Routes>
  );
}

describe('the sample’s public page', () => {
  it('renders outside the sign-in gate while the server runs the pack, and links back with its reason', async () => {
    offered.names = ['example'];
    render(<MemoryRouter initialEntries={['/example-sign-in']}><PublicRoutes /></MemoryRouter>);
    expect(await screen.findByRole('heading', { name: 'Example sign-in' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Back to sign-in' }).getAttribute('href')).toMatch(/\?example_sign_in=declined$/);
  });

  it('holds its address, rather than falling through, until the server has said', () => {
    offered.names = null;
    render(<MemoryRouter initialEntries={['/example-sign-in']}><PublicRoutes /></MemoryRouter>);
    expect(screen.queryByText('the app shell or the sign-in page')).toBeNull();
    expect(screen.queryByRole('heading', { name: 'Example sign-in' })).toBeNull();
  });

  it('falls through to the app where the server does not run the pack', () => {
    render(<MemoryRouter initialEntries={['/example-sign-in']}><PublicRoutes /></MemoryRouter>);
    expect(screen.getByText('the app shell or the sign-in page')).toBeInTheDocument();
  });

  it('is refused under a segment the app already takes, its own section included', () => {
    const load = () => new Promise<never>(() => {});
    for (const path of ['/example', '/auth/example', '/chat/example']) {
      expect(() => claimPublicPaths([{ pack: 'example', part: { publicPages: [{ path, load }] } }]), path).toThrow(PackClash);
    }
  });
});
