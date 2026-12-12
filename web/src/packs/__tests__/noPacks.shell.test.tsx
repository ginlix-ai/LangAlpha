import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, cleanup, render, renderHook } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { useEffect, type ReactNode } from 'react';

/**
 * A build that carries no pack: the shell's tables hold base alone, and every
 * place that named the dashboard opens the chat instead.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));

const probe = vi.hoisted(() => ({
  stubs: [] as (() => Promise<{ default: { name: string } }>)[],
  preloaded: [] as number[],
}));

vi.mock('@/lib/lazyWithMotion', async () => {
  const { createElement } = await import('react');
  const stub = (load: () => Promise<{ default: { name: string } }>) => {
    const id = probe.stubs.push(load) - 1;
    const Stub = () => createElement('i', { 'data-stub': id });
    return Object.assign(Stub, {
      preload: () => {
        probe.preloaded.push(id);
        return Promise.resolve(true);
      },
    });
  };
  return { lazyWithMotion: stub, preloadableLazy: stub };
});
vi.mock('@/pages/ChatAgent/ChatAgent', () => ({ default: function ChatAgent() { return null; } }));
vi.mock('@/components/NetworkBanner/NetworkBanner', () => ({ default: () => null }));
vi.mock('@/components/organization/RulesUnknownBanner', () => ({ default: () => null }));
vi.mock('@/components/ClaudeCodeAnnouncement/ClaudeCodeAnnouncement', () => ({ default: () => null }));
vi.mock('@/components/ui/ContextOverflowPill', () => ({ ContextOverflowPill: () => null }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/hooks/useSyncUserLocale', () => ({ useSyncUserLocale: () => {} }));
vi.mock('@/lib/preferencesChannel', () => ({ usePreferencesSync: () => {} }));
vi.mock('@/lib/whenIdle', () => ({ whenIdle: () => () => {} }));
vi.mock('@/pages/ChatAgent/routePrefetch', () => ({ preloadChatRoute: () => {} }));
vi.mock('@/hooks/useFeatures', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useFeatures')>()),
  useFeatures: () => ({ data: [{ key: 'drive', enabled: true }, { key: 'org_library', enabled: true }], isPending: false }),
}));

import Main, { preloadRouteChunk } from '@/components/Main/Main';
import { NAV_ITEMS } from '@/components/nav/navItems';
import { useNavItems } from '@/components/nav/useNavItems';
import { OPENING_PATH, appRoutePath, appSectionOf } from '@/lib/appRoutes';
import { landAfterSignIn } from '@/lib/hostedSignIn';

let landed = '';
function Landed() {
  const { pathname } = useLocation();
  useEffect(() => {
    landed = pathname;
  });
  return null;
}

function shell(children: ReactNode, at: string) {
  return (
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[at]}>
        {children}
        <Landed />
      </MemoryRouter>
    </QueryClientProvider>
  );
}

beforeEach(() => {
  probe.preloaded = [];
  cleanup();
});

describe('a build with no pack', () => {
  it('opens on the chat', () => {
    expect(OPENING_PATH).toBe('/chat');
    let to = '';
    landAfterSignIn(((path: string) => {
      to = path;
    }) as unknown as Parameters<typeof landAfterSignIn>[0]);
    expect(to).toBe('/chat');
  });

  it.each(['/nonexistent', '/dashboard', '/market', '/orders', '/news/n1', '/welcome'])(
    'sends %s where every unknown address goes',
    async (at) => {
      render(shell(<Main />, at));
      await act(async () => {});
      expect(landed).toBe('/chat');
    },
  );

  it('knows no finance section', () => {
    for (const at of ['/dashboard', '/market', '/orders', '/news/n1']) {
      expect(appSectionOf(at)).toBeNull();
      expect(appRoutePath(`http://localhost:3000${at}`, 'http://localhost:3000')).toBeNull();
    }
    expect(appSectionOf('/chat/t/t1')).toBe('chat');
  });

  it('draws no Dashboard, Market View or Orders', () => {
    const drawn = renderHook(() => useNavItems(), { wrapper: ({ children }) => shell(children, '/chat') });
    const keys = drawn.result.current.map((item) => item.key);
    expect(keys).toEqual(['/chat', '/automations', '/knowledge', '/drive', '/plugins']);
    expect(NAV_ITEMS.map((item) => item.key)).toEqual(['/chat', '/automations', '/knowledge', '/drive', '/plugins']);
    for (const key of ['/dashboard', '/market', '/orders']) expect(keys).not.toContain(key);
  });

  it('warms the chat for an address it does not know', async () => {
    expect(() => preloadRouteChunk('/market', new QueryClient())).not.toThrow();
    expect(() => preloadRouteChunk('/', new QueryClient())).not.toThrow();
    const pages = await Promise.all(probe.preloaded.map(async (id) => (await probe.stubs[id]()).default.name));
    expect(pages).toEqual(['ChatAgent', 'ChatAgent']);
    // Resolving the stub imports the whole chat page, several seconds cold.
  }, 30_000);
});
