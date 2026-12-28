/**
 * The portal's frame outlives the page it is shown on, so coming back to a
 * page it kept has to tell it, or it goes on showing what it read before.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, useLocation, useNavigate, type NavigateFunction } from 'react-router';

vi.mock('@/config/supportLinks', async (original) => ({
  ...(await original<typeof import('@/config/supportLinks')>()),
  PLATFORM_URL: '/account',
}));
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'u1', recheckSession: vi.fn() }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));

const { PortalHostProvider, usePortalHost } = await import('../PortalHost');
const { envelope } = await import('../portalMessages');
const { portalSettingsPath } = await import('../portalPaths');

let go: NavigateFunction;
function Page() {
  go = useNavigate();
  const host = usePortalHost();
  return useLocation().pathname === '/settings' ? <div ref={host?.setSlot} data-testid="slot" /> : null;
}

const frame = () => document.querySelector<HTMLIFrameElement>('iframe.portal-frame')!;

/** The portal's side of the frame: what it was told, and its answers. */
function portal() {
  const told: { type: string; path?: string; id?: number }[] = [];
  vi.spyOn(frame().contentWindow!, 'postMessage').mockImplementation((message: unknown) => {
    told.push(message as (typeof told)[number]);
  });
  const say = (message: object) => act(() => {
    window.dispatchEvent(new MessageEvent('message', {
      data: { ...envelope({ type: 'theme', theme: 'light' }), title: 'Usage', ...message },
      origin: window.location.origin,
      source: frame().contentWindow,
    }));
  });
  return { say, moves: () => told.filter((m) => m.type === 'navigate').map((m) => m.path) };
}

const USAGE = '/usage?thread=t1';

async function openUsage() {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[portalSettingsPath(USAGE)]}>
        <PortalHostProvider><Page /></PortalHostProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  await screen.findByTestId('slot');
  const p = portal();
  act(() => { frame().dispatchEvent(new Event('load')); });
  p.say({ type: 'ready', path: USAGE });
  expect(frame().style.visibility).toBe('visible');
  return p;
}

afterEach(() => vi.restoreAllMocks());

describe('coming back to the page the portal kept', () => {
  it('tells the portal once, and shows the frame without waiting for an answer', async () => {
    const p = await openUsage();
    expect(p.moves()).toEqual([]);

    await act(async () => { await go('/chat'); });
    expect(frame().style.visibility).toBe('hidden');

    await act(async () => { await go(portalSettingsPath(USAGE)); });
    expect(p.moves()).toEqual([USAGE]);
    expect(frame().style.visibility).toBe('visible');
  });

  it('sends another page as a move, and hides the frame until it lands', async () => {
    const p = await openUsage();
    await act(async () => { await go('/chat'); });
    await act(async () => { await go(portalSettingsPath('/billing')); });
    expect(p.moves()).toEqual(['/billing']);
    expect(frame().style.visibility).toBe('hidden');
    p.say({ type: 'location', path: '/billing', id: 1 });
    expect(frame().style.visibility).toBe('visible');
    expect(p.moves()).toEqual(['/billing']);
  });
});
