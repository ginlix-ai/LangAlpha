import { describe, it, expect, vi } from 'vitest';
import { createElement, useEffect, type ComponentType, type ReactNode } from 'react';
import { readFileSync, readdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { act, cleanup, fireEvent, render } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import i18n from '@/i18n';
import type { DesktopMenuCommand } from '@/lib/desktop';

/**
 * Writes what the app shell's tables hold, read through the shell itself where
 * that is cheap (the routes Main draws, the nav as its hooks draw it, the menu
 * commands as the handler carries them out) and from the source text where it
 * is not, so a refactor of those tables can be held to the same JSON before
 * and after. Runs only with `REGISTRY_DUMP=<file>`.
 */

const DUMP = process.env.REGISTRY_DUMP;
const SRC = path.resolve(__dirname, '..');

const probe = vi.hoisted(() => ({
  stubs: [] as { kind: 'motion' | 'plain'; load: () => Promise<{ default: { name: string } }>; copy: string[] | null }[],
  preloaded: [] as number[],
  chatPreloads: [] as string[],
  features: [] as { key: string; enabled: boolean }[],
  ordersVisible: undefined as boolean | undefined,
  declared: [] as string[],
  onCommand: null as null | ((command: { command: string; path?: string }) => void),
}));

vi.mock('@/i18n', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/i18n')>()),
  withCopy: (load: () => Promise<unknown>, namespaces: readonly string[]) =>
    Object.assign(() => load(), { copy: [...namespaces] }),
}));

vi.mock('@/lib/lazyWithMotion', async () => {
  const { createElement: h } = await import('react');
  const stub = (kind: 'motion' | 'plain') => (load: (() => Promise<{ default: { name: string } }>) & { copy?: string[] }) => {
    const id = probe.stubs.length;
    probe.stubs.push({ kind, load, copy: load.copy ?? null });
    const Stub = () => h('i', { 'data-stub': id });
    return Object.assign(Stub, {
      preload: () => {
        probe.preloaded.push(id);
        return Promise.resolve(true);
      },
    });
  };
  return { lazyWithMotion: stub('motion'), preloadableLazy: stub('plain') };
});

const { page, nothing } = vi.hoisted(() => ({
  page: (name: string) => () => ({ default: Object.defineProperty(() => null, 'name', { value: name }) }),
  nothing: () => ({ default: () => null }),
}));
vi.mock('@/pages/Dashboard/Dashboard', page('Dashboard'));
vi.mock('@/pages/ChatAgent/ChatAgent', page('ChatAgent'));
vi.mock('@/pages/MarketView/MarketView', page('MarketView'));
vi.mock('@/pages/Detail/NewsDetailPage', page('NewsDetailPage'));
vi.mock('@/pages/Automations/Automations', page('Automations'));
vi.mock('@/pages/Orders/Orders', page('Orders'));
vi.mock('@/pages/Library/Library', page('Library'));
vi.mock('@/pages/Drive/Drive', page('Drive'));
vi.mock('@/pages/Plugins/Plugins', page('Plugins'));
vi.mock('@/pages/Settings/Settings', page('Settings'));

vi.mock('@/components/NetworkBanner/NetworkBanner', nothing);
vi.mock('@/components/organization/RulesUnknownBanner', nothing);
vi.mock('@/components/ClaudeCodeAnnouncement/ClaudeCodeAnnouncement', nothing);
vi.mock('@/components/ui/ContextOverflowPill', () => ({ ContextOverflowPill: () => null }));
vi.mock('@/components/PageLoading/PageLoading', () => ({ default: () => null }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/hooks/useSyncUserLocale', () => ({ useSyncUserLocale: () => {} }));
vi.mock('@/lib/preferencesChannel', () => ({ usePreferencesSync: () => {} }));
vi.mock('@/lib/whenIdle', () => ({
  whenIdle: (run: () => void) => {
    run();
    return () => {};
  },
}));
vi.mock('@/pages/ChatAgent/routePrefetch', () => ({
  preloadChatRoute: (pathname: string) => probe.chatPreloads.push(pathname),
}));
vi.mock('@/hooks/useFeatures', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useFeatures')>()),
  useFeatures: () => ({ data: probe.features, isPending: false }),
}));
vi.mock('@/hooks/useOrdersVisible', () => ({ useOrdersVisible: () => probe.ordersVisible }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/components/CreateWorkspaceHost', () => ({ useOpenCreateWorkspace: () => () => {} }));
vi.mock('@/components/CommandPalette/useVerbs', () => ({
  usePlace: () => ({ pending: false, workspaceId: undefined }),
  useNewThread: () => () => {},
}));
vi.mock('@/lib/desktop', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/desktop')>()),
  canDesktopSettings: () => false,
  setMenuCommands: (commands: string[]) => {
    probe.declared = [...commands];
  },
  onMenuCommand: (callback: (command: { command: string; path?: string }) => void) => {
    probe.onCommand = callback;
    return () => {};
  },
}));

const ALL_FEATURES = ['org_library', 'drive'].map((key) => ({ key, enabled: true }));

/** Every path a shell route is drawn at today, plus addresses no route takes. */
const PROBE_PATHS = [
  '/', '/dashboard', '/chat', '/chat/t/t1/k1', '/chat/t/t1', '/chat/w1', '/market', '/automations',
  '/orders', '/library', '/drive', '/plugins', '/connectors', '/settings', '/news/n1', '/nonexistent',
];
const PROBE_SEGMENTS = [
  '', 'dashboard', 'chat', 'market', 'news', 'automations', 'orders', 'library', 'drive', 'plugins',
  'settings', 'connectors', 'nonexistent',
];
const MENU_COMMANDS: DesktopMenuCommand[] = [
  'new-thread', 'new-workspace', 'toggle-sidebar', 'export-pdf', 'open-settings', 'go-chief-of-staff',
  'go-market', 'go-automations', 'go-orders',
];

let landed = '';
function Landed() {
  const { pathname, search } = useLocation();
  useEffect(() => {
    landed = pathname + search;
  });
  return null;
}

function withShell(children: ReactNode, at: string) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return createElement(
    QueryClientProvider,
    { client: queryClient },
    createElement(MemoryRouter, { initialEntries: [at] }, children, createElement(Landed)),
  );
}

const flush = () => act(async () => {
  for (let i = 0; i < 20; i += 1) await Promise.resolve();
});

async function pageOf(id: number): Promise<string> {
  return (await probe.stubs[id].load()).default.name;
}

async function stubInfo(id: number) {
  const stub = probe.stubs[id];
  return { page: await pageOf(id), lazy: stub.kind, copy: stub.copy };
}

function sourceOf(file: string) {
  return readFileSync(path.join(SRC, file), 'utf8');
}

/** The opening path a place names: a literal there, or the base module's export. */
async function openingAt(file: string, site: RegExp): Promise<string> {
  const match = site.exec(sourceOf(file));
  if (!match) throw new Error(`no opening site in ${file}`);
  const named = match[1];
  if (named.startsWith("'")) return named.slice(1, -1);
  const routes = (await import('@/lib/appRoutes')) as Record<string, unknown>;
  const value = routes[named];
  if (typeof value !== 'string') throw new Error(`${file} names ${named}, which @/lib/appRoutes does not export`);
  return value;
}

function iconName(icon: unknown): string {
  return (icon as { displayName?: string }).displayName ?? '';
}

type Catalog = { [key: string]: string | Catalog };

/** A catalog's leaves as `a.b.c` to value, sorted by key. */
function flatten(node: Catalog, prefix = '', out: Record<string, string> = {}): Record<string, string> {
  for (const [key, value] of Object.entries(node)) {
    const at = prefix ? `${prefix}.${key}` : key;
    if (typeof value === 'string') out[at] = value;
    else flatten(value, at, out);
  }
  return prefix ? out : Object.fromEntries(Object.entries(out).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

/** Namespace folders on disk, base and every pack's, whether or not the build selects the pack. */
function namespaceCandidates(): string[] {
  const folders = (dir: string) => {
    try {
      return readdirSync(dir, { withFileTypes: true }).filter((e) => e.isDirectory()).map((e) => e.name);
    } catch {
      return [];
    }
  };
  const packs = folders(path.join(SRC, 'packs')).flatMap((pack) => folders(path.join(SRC, 'packs', pack, 'locales')));
  const names = [...folders(path.join(SRC, 'locales')), ...packs].filter((ns) => !ns.startsWith('+') && ns !== '__tests__');
  return ['translation', ...[...new Set(names)].sort()];
}

/** Every catalog as the app's loader reads it, per locale and namespace, and the names it has no catalog for. */
async function catalogsAsLoaded() {
  const backend = (i18n.services.backendConnector as { backend: { read: (lng: string, ns: string, cb: (err: unknown, data?: unknown) => void) => void } }).backend;
  const read = (lng: string, ns: string) => new Promise<Catalog | null>((resolve) => {
    backend.read(lng, ns, (err, data) => resolve(err ? null : (data as Catalog)));
  });
  const catalogs: Record<string, Record<string, Record<string, string>>> = {};
  const absent: string[] = [];
  for (const lng of ['en-US', 'zh-CN']) {
    catalogs[lng] = {};
    for (const ns of namespaceCandidates()) {
      const data = await read(lng, ns);
      if (data) catalogs[lng][ns] = flatten(data);
      else absent.push(`${lng}/${ns}`);
    }
  }
  return { catalogs, absent };
}

describe.skipIf(!DUMP)('registry dump', () => {
  it('writes the shell tables', async () => {
    const { default: Main, preloadRouteChunk } = await import('@/components/Main/Main');
    const { appSectionOf, appRoutePath } = await import('@/lib/appRoutes');
    const { NAV_ITEMS } = await import('@/components/nav/navItems');
    const { useNavItems, useDesktopNavItems } = await import('@/components/nav/useNavItems');
    const { landAfterSignIn } = await import('@/lib/hostedSignIn');
    const { SidebarCorner } = await import('@/components/Sidebar/SidebarCorner');
    const { default: MenuCommandHandler } = await import('@/lib/desktopMenuCommands/MenuCommandHandler');

    // Warmed once the shell is idle, in WARM_ORDER.
    probe.features = ALL_FEATURES;
    probe.preloaded = [];
    render(withShell(createElement(Main), '/chat'));
    await flush();
    const warmOrder = await Promise.all(probe.preloaded.map(pageOf));
    cleanup();

    const routes: Record<string, unknown> = {};
    for (const featuresOn of [true, false]) {
      probe.features = featuresOn ? ALL_FEATURES : [];
      for (const at of PROBE_PATHS) {
        const { container } = render(withShell(createElement(Main), at));
        await flush();
        const id = container.querySelector('[data-stub]')?.getAttribute('data-stub');
        routes[`${at} features=${featuresOn ? 'on' : 'off'}`] = {
          drawn: id == null ? null : await stubInfo(Number(id)),
          landedAt: landed,
        };
        cleanup();
      }
    }

    const queryClient = new QueryClient();
    const preloads: Record<string, unknown> = {};
    for (const segment of PROBE_SEGMENTS) {
      probe.preloaded = [];
      probe.chatPreloads = [];
      preloadRouteChunk(`/${segment}`, queryClient);
      preloads[`/${segment}`] = {
        warms: await Promise.all(probe.preloaded.map(pageOf)),
        chatRoute: probe.chatPreloads,
      };
    }

    const sections = Object.fromEntries(PROBE_PATHS.map((p) => [p, appSectionOf(p)]));
    const routePaths = Object.fromEntries(
      PROBE_PATHS.map((p) => [p, appRoutePath(`http://localhost:3000${p}?q=1#h`, 'http://localhost:3000')]),
    );

    const navItems = NAV_ITEMS.map((item) => ({
      key: item.key,
      icon: iconName(item.icon),
      labelKey: item.labelKey,
      match: item.match,
      state: item.state ?? null,
      requires: item.requires ?? item.gate?.name ?? null,
    }));
    const drawn: Record<string, unknown> = {};
    for (const orders of [true, false, undefined]) {
      probe.ordersVisible = orders;
      for (const featuresOn of [true, false]) {
        probe.features = featuresOn ? ALL_FEATURES : [];
        const wrapper = ({ children }: { children: ReactNode }) => withShell(children, '/chat');
        const nav = (await import('@testing-library/react')).renderHook(
          () => ({ items: useNavItems(), desktop: useDesktopNavItems() }),
          { wrapper },
        );
        drawn[`orders=${String(orders)} features=${featuresOn ? 'on' : 'off'}`] = {
          nav: nav.result.current.items.map((item) => item.key),
          desktop: nav.result.current.desktop.map((item) => `${item.key}:${item.labelKey}`),
        };
        nav.unmount();
      }
    }

    const pageDrafts = Object.fromEntries(
      NAV_ITEMS.flatMap((item) => (item.draftKey ? [[item.key, item.draftKey]] : []))
        .sort(([a], [b]) => a.localeCompare(b)),
    );

    const menu: Record<string, unknown> = {};
    for (const orders of [true, false]) {
      probe.ordersVisible = orders;
      const { unmount } = render(withShell(createElement(MenuCommandHandler), '/chat'));
      await flush();
      const declared = [...probe.declared].sort();
      const goes: Record<string, string> = {};
      for (const command of MENU_COMMANDS) {
        landed = '';
        act(() => probe.onCommand?.({ command }));
        await flush();
        goes[command] = landed;
        act(() => probe.onCommand?.({ command: 'open', path: '/chat' }));
        await flush();
      }
      for (const at of ['/', ...PROBE_PATHS.slice(1)]) {
        act(() => probe.onCommand?.({ command: 'open', path: '/chat' }));
        await flush();
        act(() => probe.onCommand?.({ command: 'open', path: at }));
        await flush();
        goes[`open ${at}`] = landed;
      }
      menu[`orders=${orders}`] = { declared, goes };
      unmount();
    }

    let signedInTo = '';
    landAfterSignIn(((to: string) => {
      signedInTo = to;
    }) as unknown as Parameters<typeof landAfterSignIn>[0]);

    const peek = { panelHover: undefined, toggleHover: undefined } as unknown as Parameters<typeof SidebarCorner>[0]['peek'];
    const corner = render(
      withShell(
        createElement(SidebarCorner as ComponentType<Parameters<typeof SidebarCorner>[0]>, {
          hidden: false,
          onToggleHidden: () => {},
          peek,
          cornerRef: null,
        }),
        '/chat',
      ),
    );
    const brand = corner.container.querySelector('.sidebar-brand') as HTMLElement;
    fireEvent.click(brand);
    await flush();
    const cornerOpening = { goes: landed, label: brand.getAttribute('aria-label') };
    cleanup();

    const opening = {
      catchAll: (routes['/nonexistent features=on'] as { landedAt: string }).landedAt,
      featureRouteOff: (routes['/library features=off'] as { landedAt: string }).landedAt,
      preloadFallback: (preloads['/nonexistent'] as { warms: string[] }).warms,
      preloadEmpty: (preloads['/'] as { warms: string[] }).warms,
      rootRedirect: await openingAt('App.tsx', /resume \?\? ('[^']*'|\w+)\} replace/),
      hostedSignIn: signedInTo,
      sidebarCorner: cornerOpening,
      setupWizard: await openingAt('pages/Setup/SetupWizard.tsx', /skipSetup\(\);\s*navigate\(('[^']*'|\w+)\);/),
      doneStep: await openingAt('pages/Setup/steps/DoneStep.tsx', /returnFromSetup\(\)\) return;\s*navigate\(('[^']*'|\w+), \{ replace: true \}\);/),
      menuOpenRoot: (menu['orders=true'] as { goes: Record<string, string> }).goes['open /'],
      language: i18n.language,
    };

    const i18nCatalogs = await catalogsAsLoaded();

    const dump = { routes, warmOrder, preloads, sections, routePaths, navItems, drawn, pageDrafts, menu, opening, i18n: i18nCatalogs };
    writeFileSync(DUMP!, `${JSON.stringify(dump, null, 2)}\n`);
    expect(Object.keys(routes).length).toBe(PROBE_PATHS.length * 2);
  });
});
