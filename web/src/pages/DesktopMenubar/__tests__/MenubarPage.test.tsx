import { useEffect } from 'react';
import { act, screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';

// Platform sign-in; read as the modules below load.
vi.stubEnv('VITE_HOST_MODE', 'platform');

type Said = (event: string, session: unknown) => void;
const h = vi.hoisted(() => ({ say: null as Said | null, feeds: [] as string[], setTrayItems: vi.fn() }));

vi.mock('@/lib/supabase', () => ({
  supabase: {
    auth: {
      getSession: () => new Promise(() => {}),
      onAuthStateChange: (say: Said) => {
        h.say = say;
        return { data: { subscription: { unsubscribe: () => {} } } };
      },
    },
  },
}));
vi.mock('@/lib/desktop', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/desktop')>()),
  setTrayItems: h.setTrayItems,
}));
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', () => ({
  ThreadLifecycleFeed: function Feed() {
    useEffect(() => {
      h.feeds.push('open');
      return () => void h.feeds.push('close');
    }, []);
    return <p>feed</p>;
  },
}));
vi.mock('@/lib/desktopNotifications/DesktopNotifier', () => ({ DesktopNotifier: () => null }));
vi.mock('../MenubarPanel', () => ({ MenubarPanel: () => null }));
vi.mock('../menubarParts', () => ({ menubarPartsFor: () => ({ trays: [] }) }));

const { AuthProvider } = await import('@/contexts/AuthContext');
const { default: MenubarPage } = await import('../MenubarPage');

it('starts over for an account whose sign-in arrives together with the last one\'s sign-out', async () => {
  vi.stubGlobal('fetch', vi.fn(() => new Promise(() => {})));
  const as = (id: string) => ({ user: { id }, access_token: id, expires_at: 4102444800 });
  renderWithProviders(<AuthProvider><MenubarPage /></AuthProvider>);
  await act(async () => h.say!('SIGNED_IN', as('ana')));
  expect(screen.getByText('feed')).toBeInTheDocument();
  h.setTrayItems.mockClear();

  await act(async () => {
    h.say!('SIGNED_OUT', null);
    h.say!('SIGNED_IN', as('ben'));
  });

  expect(h.feeds).toEqual(['open', 'close', 'open']);
  expect(h.setTrayItems).toHaveBeenCalledWith([], expect.anything());
  vi.unstubAllGlobals();
});
