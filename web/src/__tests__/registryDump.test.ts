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
vi.mock('@/hooks/useOrdersVisible', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useOrdersVisible')>()),
  useOrdersVisible: () => probe.ordersVisible,
}));

// The Settings page and the Plugins page's parts, drawn with every section's
// panel as a named stub, so the dump holds which panel each section draws.
const settingsProbe = vi.hoisted(() => ({
  on: false,
  portal: null as null | { nav: unknown; status: string; want: () => void; open: () => void; setSlot: () => void },
  tradingLevel: undefined as string | undefined,
  tradingAllowed: true,
}));
const panelStub = vi.hoisted(() => (name: string, isDefault = false) => async () => {
  const { createElement: h } = await import('react');
  const Panel = () => h('i', { 'data-panel': name });
  return isDefault ? { default: Panel } : { [name]: Panel };
});
vi.mock('@/pages/Settings/panels/AccountPanel', panelStub('AccountPanel'));
vi.mock('@/pages/Settings/panels/InvestingProfilePanel', panelStub('InvestingProfilePanel'));
vi.mock('@/pages/Settings/panels/GeneralPanel', panelStub('GeneralPanel'));
vi.mock('@/pages/Settings/panels/AppearancePanel', panelStub('AppearancePanel'));
vi.mock('@/pages/Settings/panels/ChatPanel', panelStub('ChatPanel'));
vi.mock('@/pages/Settings/panels/ArtifactsPanel', panelStub('ArtifactsPanel'));
vi.mock('@/pages/Settings/panels/DesktopPanel', panelStub('DesktopPanel'));
vi.mock('@/pages/Settings/panels/AgentPanel', panelStub('AgentPanel'));
vi.mock('@/pages/Settings/panels/ComputersPanel', panelStub('ComputersPanel'));
vi.mock('@/pages/Settings/panels/ModelsPanel', panelStub('ModelsPanel'));
vi.mock('@/pages/Settings/panels/TradingPermissionSection', panelStub('TradingPermissionSection'));
vi.mock('@/pages/Settings/panels/ExperimentsPanel', panelStub('ExperimentsPanel'));
vi.mock('@/pages/Settings/panels/PlanPanel', panelStub('PlanPanel'));
vi.mock('@/pages/Settings/panels/IntegrationsPanel', panelStub('IntegrationsPanel'));
vi.mock('@/pages/Settings/panels/ServerPanel', panelStub('ServerPanel', true));
vi.mock('@/pages/ChatAgent/components/ComputersDialogHost', async (importOriginal) => {
  const { createElement: h } = await import('react');
  const Original = (await importOriginal<typeof import('@/pages/ChatAgent/components/ComputersDialogHost')>()).default;
  return {
    default: (props: Parameters<typeof Original>[0]) => (settingsProbe.on ? null : h(Original, props)),
  };
});
vi.mock('@/hooks/useUser', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/hooks/useUser')>();
  return {
    ...original,
    useUser: (...args: Parameters<typeof original.useUser>) => {
      const read = original.useUser(...args);
      return settingsProbe.on ? { ...read, isLoading: false } : read;
    },
  };
});
vi.mock('@/hooks/usePreferences', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/hooks/usePreferences')>();
  return {
    ...original,
    usePreferences: () => {
      const read = original.usePreferences();
      return settingsProbe.on ? { ...read, isLoading: false } : read;
    },
  };
});
vi.mock('@/components/AccountPortal/PortalHost', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/components/AccountPortal/PortalHost')>()),
  usePortalHost: () => settingsProbe.portal,
}));
vi.mock('@/hooks/useTradingPermission', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/hooks/useTradingPermission')>();
  return {
    ...original,
    useTradingPermission: () => {
      const read = original.useTradingPermission();
      return settingsProbe.on ? { ...read, data: settingsProbe.tradingLevel ? { level: settingsProbe.tradingLevel } : undefined } : read;
    },
  };
});
vi.mock('@/hooks/useAccount', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/hooks/useAccount')>();
  return {
    ...original,
    useRule: (rule: Parameters<typeof original.useRule>[0]) => {
      const read = original.useRule(rule);
      return settingsProbe.on && rule === 'trading'
        ? { allowed: settingsProbe.tradingAllowed, who: { start: 'Acme', mid: 'Acme' } }
        : read;
    },
  };
});
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/components/CreateWorkspaceHost', () => ({ useOpenCreateWorkspace: () => () => {} }));
vi.mock('@/components/CommandPalette/useVerbs', () => ({
  usePlace: () => ({ pending: false, workspaceId: undefined }),
  useNewThread: () => () => {},
}));
const onboardingProbe = vi.hoisted(() => ({ desktop: undefined as boolean | undefined }));
vi.mock('@/lib/desktop', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/desktop')>();
  return {
  ...original,
  isDesktopShell: () => onboardingProbe.desktop ?? original.isDesktopShell(),
  canDesktopSettings: () => false,
  setMenuCommands: (commands: string[]) => {
    probe.declared = [...commands];
  },
  onMenuCommand: (callback: (command: { command: string; path?: string }) => void) => {
    probe.onCommand = callback;
    return () => {};
  },
  };
});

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

    Object.assign(shellDump, { routes, warmOrder, preloads, sections, routePaths, navItems, drawn, pageDrafts, menu, opening });
    expect(Object.keys(routes).length).toBe(PROBE_PATHS.length * 2);
  });

  it('writes the settings and plugins tables', async () => {
    const settings = await settingsTables();
    const plugins = await pluginsTables();
    const i18nCatalogs = await catalogsAsLoaded();
    Object.assign(laterDump, { settings, plugins, i18n: i18nCatalogs });
    expect(Object.keys(shellDump)).toHaveLength(10);
  });

  it('writes the chat tables', async () => {
    laterDump.chat = await chatTables();
    expect(Object.keys(laterDump)).toHaveLength(4);
  });

  // Last, since reading the deployments' filters loads the registry afresh per host mode.
  it('writes the onboarding tables', async () => {
    const onboarding = await onboardingTables();
    const dump = { ...shellDump, ...laterDump, onboarding };
    writeFileSync(DUMP!, `${JSON.stringify(dump, null, 2)}\n`);
    expect(Object.keys(laterDump)).toHaveLength(4);
  });
});

const shellDump: Record<string, unknown> = {};
const laterDump: Record<string, unknown> = {};

const ONBOARDING_PATHS = [
  '/chat', '/chat/t/x', '/chat/t/__default__', '/chat/w1', '/dashboard', '/dashboard/x', '/market', '/automations',
  '/settings', '/drive', '/welcome', '/',
];
const TASK_VISITS: [string, string][] = [
  ['/dashboard', ''], ['/market', ''], ['/chat', ''], ['/chat/t/x', ''], ['/chat/t/__default__', ''],
  ['/settings', '?tab=model'], ['/settings', '?tab=account'], ['/welcome', ''],
];

/**
 * Where this commit keeps the onboarding tables. The one part of the
 * onboarding dump that follows the code from commit to commit; everything
 * below reads through it.
 */
async function onboardingSources() {
  const registry = await import('@/pages/Onboarding/registry');
  const scenes = await import('@/pages/Onboarding/engine/introScenes');
  const paths = await import('@/pages/Onboarding/welcome/paths');
  const flowPaths = await import('@/packs/finance/welcome/paths');
  const { WELCOME } = await import('@/pages/Onboarding/registry/welcome');
  const { AFTER_SETUP_PATH } = await import('@/pages/Setup/answers/afterSetup');
  if (!WELCOME) throw new Error('no welcome flow registered');
  const load = WELCOME.load as typeof WELCOME.load & { copy?: string[] };
  return {
    registry,
    scenes,
    welcome: {
      steps: { all: [...flowPaths.WELCOME_STEPS], new: flowPaths.welcomeSteps('new'), edit: flowPaths.welcomeSteps('edit') },
      autoOpen: WELCOME.autoOpen,
      holdsBanner: WELCOME.holdsBanner,
      loaderCopy: load.copy ?? [],
      loadPage: async () => (await WELCOME.load()).default.name,
      legacyTarget: paths.legacyOnboardingTarget,
      afterSetup: AFTER_SETUP_PATH,
    },
  };
}

async function onboardingTables() {
  const { registry, scenes, welcome } = await onboardingSources();
  const { renderHook } = await import('@testing-library/react');

  const stepOf = (s: { id: string; visual: string; platformOnly?: boolean }) => ({
    id: s.id, visual: s.visual, platformOnly: s.platformOnly ?? false,
  });
  const introsOf = (intros: readonly { id: string; matchRoute: (p: string) => boolean; steps: readonly { id: string; visual: string; platformOnly?: boolean }[] }[]) =>
    intros.map((intro) => ({
      id: intro.id,
      matches: ONBOARDING_PATHS.filter((p) => intro.matchRoute(p)),
      steps: intro.steps.map(stepOf),
    }));
  const intros = introsOf(registry.PAGE_INTROS);
  const firstIntroAt = Object.fromEntries(
    ONBOARDING_PATHS.map((p) => [p, registry.PAGE_INTROS.find((intro) => intro.matchRoute(p))?.id ?? null]),
  );

  // By id: which order the registry lists them in decides nothing.
  const visuals = [...scenes.INTRO_VISUALS].sort();
  await scenes.loadIntroScenes(visuals);
  const hook = renderHook(() => scenes.useIntroScenes(visuals));
  const sceneOf = Object.fromEntries(visuals.map((v, i) => {
    const s = hook.result.current[i];
    return [v, s ? { Scene: s.Scene.name, length: s.length, anchor: s.anchor } : null];
  }));
  hook.unmount();

  const taskOf = (task: (typeof registry.GETTING_STARTED_TASKS)[number]) => ({
    id: task.id,
    titleKey: task.titleKey,
    descKey: task.descKey,
    to: task.to,
    external: task.external ?? false,
    platformOnly: task.platformOnly ?? false,
    offeredOn: task.offeredOn ?? null,
    doneWhen: task.doneWhen ?? null,
    opens: typeof task.open === 'function',
    visits: task.visitRoute ? TASK_VISITS.filter(([p, s]) => task.visitRoute!(p, s)).map(([p, s]) => p + s) : null,
  });
  const tasks = registry.GETTING_STARTED_TASKS.map(taskOf);

  const announcements = registry.ANNOUNCEMENTS.map((a) => ({ ...a }));

  const NOW = Date.parse('2026-06-01T00:00:00Z');
  const DAY = 24 * 60 * 60 * 1000;
  const created: Record<string, unknown> = {
    day: new Date(NOW - DAY).toISOString(),
    almostWeek: new Date(NOW - 7 * DAY + 60_000).toISOString(),
    week: new Date(NOW - 7 * DAY).toISOString(),
    month: new Date(NOW - 30 * DAY).toISOString(),
    garbage: 'not a date',
    none: null,
  };
  const autoOpen: Record<string, boolean> = {};
  for (const pathname of ['/dashboard', '/chat', '/welcome', '/market', '/']) {
    for (const firstRun of [true, false]) {
      for (const onboardingCompleted of [false, true]) {
        for (const welcomeSkippedAt of [null, 5]) {
          for (const [age, createdAt] of Object.entries(created)) {
            autoOpen[`${pathname} firstRun=${firstRun} completed=${onboardingCompleted} skipped=${welcomeSkippedAt} created=${age}`] =
              welcome.autoOpen({ pathname, firstRun, onboardingCompleted, welcomeSkippedAt, createdAt, now: NOW });
          }
        }
      }
    }
  }
  const holdsBanner = Object.fromEntries(ONBOARDING_PATHS.map((p) => [p, welcome.holdsBanner(p)]));

  // Each deployment's filters, read from the registry as each host mode and app loads it.
  const deployed: Record<string, unknown> = {};
  try {
    for (const platform of [false, true]) {
      for (const desktop of [false, true]) {
        vi.resetModules();
        vi.doMock('@/config/hostMode', async (importOriginal) => ({
          ...(await importOriginal<typeof import('@/config/hostMode')>()),
          isPlatformMode: platform,
          HOST_MODE: platform ? 'platform' : 'oss',
        }));
        onboardingProbe.desktop = desktop;
        const { registry: fresh } = await onboardingSources();
        deployed[`platform=${platform} desktop=${desktop}`] = {
          intros: introsOf(fresh.DEPLOYED_INTROS),
          tasksWithThisMac: fresh.DEPLOYED_TASKS.map((task) => task.id),
          tasksWithoutThisMac: fresh.DEPLOYED_TASKS.filter((task) => task.offeredOn !== 'thisMac').map((task) => task.id),
        };
      }
    }
  } finally {
    onboardingProbe.desktop = undefined;
    vi.doUnmock('@/config/hostMode');
    vi.resetModules();
  }

  return {
    intros,
    firstIntroAt,
    scenes: sceneOf,
    tasks,
    announcements,
    latestRelease: (await import('@/pages/Onboarding/engine/whatsNew')).latestReleaseVersion(registry.ANNOUNCEMENTS),
    deployed,
    welcome: {
      steps: welcome.steps,
      autoOpen,
      holdsBanner,
      loader: { page: await welcome.loadPage(), copy: [...welcome.loaderCopy].sort() },
      legacyTarget: welcome.legacyTarget('?onboarding=connect&code=c1&state=s1'),
      afterSetup: welcome.afterSetup,
    },
  };
}

/** React's generated ids, numbered by first use, since their count depends on what rendered before. */
function stableIds(html: string): string {
  const seen = new Map<string, string>();
  return html.replace(/«[^»]+»|_r_[0-9a-z]+_|:r[0-9a-z]+:/g, (id) => {
    if (!seen.has(id)) seen.set(id, `<id${seen.size}>`);
    return seen.get(id)!;
  });
}

const FAKE_PORTAL_NAV = [
  { label: null, items: [{ path: '/billing', label: 'Billing', icon: 'credit-card' }, { path: '/security', label: 'Security', icon: 'shield' }] },
  { label: 'Acme', items: [{ path: '/org/acme', label: 'Members', icon: 'users' }] },
];

async function settingsTables() {
  const sectionsModule = await import('@/pages/Settings/sections');
  const { SECTIONS, GROUPS, SETTINGS, searchableSettings, sectionShown, sectionOffered, portalPageFor, readSettingsView, settingSearchText } = sectionsModule;
  const t = (key: string) => i18n.t(key);
  const meta = (id: string) => {
    const s = (SECTIONS as Record<string, { labelKey: string; descKey: string; icon: unknown; platformOnly?: boolean; desktopOnly?: boolean; selfHostedOnly?: boolean; portalPage?: string }>)[id];
    return {
      id,
      labelKey: s.labelKey,
      descKey: s.descKey,
      icon: iconName(s.icon),
      platformOnly: s.platformOnly ?? false,
      desktopOnly: s.desktopOnly ?? false,
      selfHostedOnly: s.selfHostedOnly ?? false,
      portalPage: s.portalPage ?? null,
      shown: sectionShown(id as never),
      offeredWithPortal: sectionOffered(id as never, true),
      portalPageFor: portalPageFor(id as never) ?? null,
    };
  };
  const groups = GROUPS.map((group) => ({
    labelKey: group.labelKey,
    sections: [...group.sections],
    portalAfter: group.portalAfter ?? null,
  }));
  const drawnSections = GROUPS.flatMap((group) =>
    group.sections.map((id, position) => ({ ...meta(id), group: group.labelKey, position })),
  );
  const sectionKeys = Object.keys(SECTIONS);
  const searchable = Object.entries(SETTINGS as Record<string, {
    section: string; anchor: string; labelKey: string; descKey?: string; desktopOnly?: boolean; advanced?: boolean; feature?: string; alsoKeys?: readonly string[];
  }>).map(([id, entry]) => ({
    id,
    section: entry.section,
    anchor: entry.anchor,
    labelKey: entry.labelKey,
    descKey: entry.descKey ?? null,
    desktopOnly: entry.desktopOnly ?? false,
    advanced: entry.advanced ?? false,
    feature: entry.feature ?? null,
    alsoKeys: entry.alsoKeys ? [...entry.alsoKeys] : null,
  }));
  const found: Record<string, unknown> = {};
  for (const desktop of [false, true]) {
    for (const featuresOn of [false, true]) {
      for (const portalListed of [false, true]) {
        found[`desktop=${desktop} features=${featuresOn} portal=${portalListed}`] = searchableSettings(desktop, () => featuresOn)
          .filter((entry) => sectionOffered(entry.section, portalListed))
          .map((entry) => ({ anchor: entry.anchor, text: settingSearchText(entry, t) }));
      }
    }
  }
  const views: Record<string, unknown> = {};
  const tabs = [...sectionKeys, 'userInfo', 'nonexistent', 'console', ''];
  const hashes = ['', '#investing-profile', '#reset-preferences', '#trading-permission', '#market-data', '#theme', '#nowhere'];
  for (const tab of tabs) {
    for (const hash of hashes) {
      const params = new URLSearchParams(tab ? `tab=${tab}${tab === 'console' ? '&page=/billing' : ''}` : '');
      views[`${params} ${hash}`] = [readSettingsView(params, hash, false), readSettingsView(params, hash, true)];
    }
  }

  // The page as drawn: the rail's groups and links, the head and the panel for each address.
  const { default: Settings } = await vi.importActual<typeof import('@/pages/Settings/Settings')>('@/pages/Settings/Settings');
  const page: Record<string, unknown> = {};
  settingsProbe.on = true;
  try {
    for (const portalListed of [false, true]) {
      settingsProbe.portal = portalListed
        ? { nav: FAKE_PORTAL_NAV, status: 'ready', want: () => {}, open: () => {}, setSlot: () => {} }
        : null;
      const addresses = [
        ...sectionKeys.map((id) => `/settings?tab=${id}`),
        '/settings', '/settings?tab=userInfo', '/settings?tab=nonexistent',
        '/settings?tab=account#investing-profile', '/settings?tab=account#trading-permission',
        '/settings?tab=preferences#trading-permission', '/settings?tab=server#market-data',
      ];
      for (const at of addresses) {
        landed = '';
        const { container } = render(withShell(createElement(Settings), at));
        await flush();
        page[`portal=${portalListed} ${at}`] = {
          landedAt: landed,
          title: container.querySelector('.settings-head h1')?.textContent ?? null,
          def: container.querySelector('.settings-head p')?.textContent ?? null,
          panel: container.querySelector('[data-panel]')?.getAttribute('data-panel') ?? null,
          rail: [...container.querySelectorAll('.settings-rail a')].map((a) => ({
            text: a.textContent,
            href: a.getAttribute('href'),
            current: a.getAttribute('aria-current'),
          })),
          railHtml: stableIds(container.querySelector('.settings-rail')?.outerHTML ?? ''),
        };
        cleanup();
      }
    }
  } finally {
    settingsProbe.on = false;
    settingsProbe.portal = null;
  }

  // The palette's settings rows, as the palette's own hook builds them.
  const { useLocalSources } = await import('@/components/CommandPalette/useLocalSources');
  const { renderHook } = await import('@testing-library/react');
  const palette: Record<string, unknown> = {};
  for (const featuresOn of [false, true]) {
    probe.features = featuresOn ? [{ key: 'shared_workspaces_member_context', enabled: true }] : [];
    const verbs = {
      t,
      newWork: { workspaceId: undefined, canStartThread: false, where: '' },
      openInNewTab: null,
    } as unknown as Parameters<typeof useLocalSources>[0];
    const wrapper = ({ children }: { children: ReactNode }) => withShell(children, '/chat');
    const hook = renderHook(() => useLocalSources(verbs), { wrapper });
    palette[`features=${featuresOn}`] = hook.result.current.settings.map((item) => ({
      id: item.id,
      icon: iconName(item.icon),
      title: item.title,
      meta: item.meta ?? null,
      keywords: item.keywords ?? null,
    }));
    hook.unmount();
  }
  probe.features = [];

  return { groups, drawnSections, sectionKeys, searchable, found, views, page, palette };
}

/** A component's own name, through a memo or a forwardRef. */
function componentName(component: unknown): string {
  const c = component as { displayName?: string; name?: string; type?: unknown; render?: { name?: string } } | null;
  if (!c) return '<none>';
  return c.displayName ?? (c.name || (c.type ? componentName(c.type) : c.render?.name ?? '<anonymous>'));
}

const CHAT_NOW = Date.parse('2026-07-14T19:45:00Z');

/** One artifact per type the chat draws, rich enough that its card fills in. */
const CHAT_SAMPLES: Record<string, Record<string, unknown>> = {
  stock_prices: {
    type: 'stock_prices', symbol: 'ACME', price_currency: 'USD',
    ohlcv: [
      { date: '2026-07-10', open: 98, high: 101, low: 97, close: 100, volume: 1200 },
      { date: '2026-07-13', open: 100, high: 102, low: 99, close: 101.5, volume: 900 },
      { date: '2026-07-14', open: 101.5, high: 104, low: 100.5, close: 103.25, volume: 1500 },
    ],
    stats: { period_change_pct: 3.25, period_high: 104, period_low: 97, avg_volume: 1200, volatility: 1.1, ma_20: 99, ma_50: 95 },
  },
  quote: {
    type: 'quote', as_of: '2026-07-14 14:32:05 ET', as_of_ts: 1784140325000,
    quotes: [
      { symbol: 'ACME', name: 'Acme Corp', price: 190.5, change: 1.2, change_percent: 0.63, low: 188, high: 191, open: 189, previous_close: 189.3, volume: 5000000, market_status: 'open', currency: 'USD' },
      { symbol: 'BETA', name: 'Beta Inc', price: 51.2, change: -0.4, change_percent: -0.78, low: 50.9, high: 52, market_status: 'open', currency: 'USD' },
    ],
  },
  company_overview: {
    type: 'company_overview', symbol: 'ACME.HK', name: '甲公司', nameEn: 'Acme Holdings', currency: 'HKD', reportedCurrency: 'CNY',
    quote: { price: 436.6, change: -3.4, changePct: -0.77, marketCap: 4.1e12, open: 440, previousClose: 440, dayLow: 430, dayHigh: 441, yearLow: 300, yearHigh: 500 },
  },
  market_indices: {
    type: 'market_indices',
    indices: { '^GSPC': { name: 'S&P 500', ohlcv: [{ close: 5000 }, { close: 5100 }], stats: { period_change_pct: 1.5 } } },
  },
  sector_performance: {
    type: 'sector_performance',
    sectors: [{ sector: 'Technology', changePercentage: 2.1 }, { sector: 'Energy', changePercentage: -0.8 }],
  },
  market_overview: {
    type: 'market_overview', region: 'us', date: '2026-07-14',
    indices: { type: 'market_indices', indices: { '^GSPC': { name: 'S&P 500', ohlcv: [{ close: 5000 }, { close: 5100 }], stats: { period_change_pct: 1.5 } } } },
    sectors: { type: 'sector_performance', sectors: [{ sector: 'Technology', changePercentage: 2.1 }] },
  },
  sec_filing: {
    type: 'sec_filing', symbol: 'ACME', filing_type: '10-K', filing_date: '2026-02-01', period_end: '2025-12-31', cik: '0000001',
    sections_extracted: 5, recent_8k_count: 2, source_url: 'https://www.sec.gov/acme', has_earnings_call: true,
  },
  stock_screener: {
    type: 'stock_screener', count: 2, filters: { Sector: 'Technology', 'Mkt Cap >': '$10.00B' },
    results: [
      { symbol: 'ACME', companyName: 'Acme Corp', price: 186.26, marketCap: 4.53e12, change: 1.7 },
      { symbol: 'BETA', companyName: 'Beta Inc', price: 51.2, marketCap: 838.2e9, change: -0.42 },
    ],
  },
  options_chain: {
    type: 'options_chain', underlying: 'ZZZZ', contract_type: 'call', currency: 'USD', as_of_ts: 1784140325000,
    results: [
      { ticker: 'O:ZZZZ261120C00330000', contract_type: 'call', strike_price: 330, expiration_date: '2026-11-20', session: { close: 15, change: -3.9, change_percent: -20.8, volume: 9, last_updated: '2026-07-14 09:50:02', stale: false } },
      { ticker: 'O:ZZZZ261120C00332500', contract_type: 'call', strike_price: 332.5, expiration_date: '2026-11-20', session: { close: 17.48, change: 0, change_percent: 0, volume: 14, last_updated: '2026-07-13 16:10:02', stale: true } },
    ],
  },
  market_movers: {
    type: 'market_movers', direction: 'gainers', as_of_ts: 1784140325000,
    results: [{ symbol: 'ACME', name: 'Acme Corp', price: 10, change: 1, change_percent: 11.1, volume: 1000, currency: 'USD' }],
  },
  automations: {
    type: 'automations', mode: 'list', total: 1,
    automations: [{ automation_id: 'a1', name: 'Morning check', status: 'active', trigger_type: 'cron', schedule: '0 9 * * 1-5', next_run_at: '2026-07-15T13:00:00Z' }],
  },
  preview_url: { type: 'preview_url', url: 'https://preview.example.com/', port: 3000, command: 'npm run dev', title: 'App' },
  artifact_comment: { type: 'artifact_comment', artifact_id: 'art-1', comment_id: 'cmt-1', number: 1 },
  web_search: {
    type: 'web_search', query: 'acme guidance',
    results: [{ title: 'Result 1', url: 'https://example1.com/page' }, { title: 'Result 2', url: 'https://example2.com/page' }],
  },
  order_receipt: { type: 'order_receipt', status: 'filled', symbol: 'ACME', side: 'buy', quantity: 1 },
  message_delivery: { type: 'message_delivery', status: 'sent', platform: 'slack', address: '#general' },
};

const TOOL_ARG_SETS: (Record<string, unknown> | undefined)[] = [
  undefined,
  {},
  {
    symbol: 'nvda', symbols: ['AAPL', 'MSFT'], underlying: 'spy', direction: 'losers', action: 'unwatch', timeframe: '1hour',
    query: 'q', pattern: 'p*', url: 'https://example.com/x', description: 'desc', name: 'nm', timeout: 5, source: '/a/b.txt',
  },
  { symbol: 'AAPL', direction: 'gainers', action: 'watch', symbols: ['A'], timeframe: 'weird' },
  { action: 'cancel' },
  { targets: [{ symbol: 'A' }] },
  { file_path: '/home/workspace/notes/a.md' },
];

async function chatTables() {
  const cardsModule = await import('@/pages/ChatAgent/components/charts/InlineArtifactCards');
  const { INLINE_ARTIFACT_MAP, INLINE_ARTIFACT_TOOLS, isInlineArtifactReady, chartSymbolOf, openCardTarget } = cardsModule;
  const { artifactPanel } = await import('@/pages/ChatAgent/components/charts/panelArtifacts');
  const toolDisplay = await import('@/pages/ChatAgent/components/toolDisplayConfig');
  const { projectMessageContent } = await import('@/pages/ChatAgent/components/messageList/contentProjection');
  const { detailPanelWidth } = await import('@/pages/ChatAgent/components/filePanel/detailWidth');
  const { CardColumn } = await import('@/pages/ChatAgent/components/charts/TermCard');
  const { TermPanel } = await import('@/pages/ChatAgent/components/charts/TermPanel');
  const { USER_DATA_FILES } = await import('@/pages/ChatAgent/utils/agentPaths');
  const t = i18n.t.bind(i18n) as unknown as Parameters<typeof toolDisplay.getDisplayName>[1];
  const sortedKeys = <T,>(record: Record<string, T>) => Object.keys(record).sort();

  const cardTypes = sortedKeys(INLINE_ARTIFACT_MAP);
  const cards = Object.fromEntries(cardTypes.map((type) => [type, componentName(INLINE_ARTIFACT_MAP[type])]));
  const toolGates = [...INLINE_ARTIFACT_TOOLS].sort();

  const readyTools: (string | null)[] = [...toolGates, 'unknown_tool', 'mcp__acme__get_quote', '', null];
  const readyArtifacts: [string, unknown][] = [
    ...cardTypes.map((type): [string, unknown] => [type, { type }]),
    ['unknown_a', { type: 'unknown_a' }], ['unknown_b', { type: 'unknown_b' }],
    ['untyped', {}], ['null', null], ['string', 'quote'],
  ];
  const ready = Object.fromEntries(readyTools.map((tool) => [
    String(tool),
    readyArtifacts.filter(([, artifact]) => isInlineArtifactReady(tool, artifact)).map(([name]) => name),
  ]));

  const chartSamples: Record<string, Record<string, unknown> | null> = {
    quote: { type: 'quote', symbol: 'aapl' },
    quoteVenue: { type: 'quote', symbol: '600519.SH' },
    stockPrices: { type: 'stock_prices', symbol: 'NVDA' },
    stockPricesNoSymbol: { type: 'stock_prices' },
    companyOverview: { type: 'company_overview', symbol: 'AAPL' },
    malformed: { type: 'quote', symbol: 42 },
    notATicker: { type: 'quote', symbol: 'not a ticker!!' },
    unknown: { type: 'unknown_a', symbol: 'AAPL' },
    none: null,
  };
  const charts = Object.fromEntries(Object.entries(chartSamples).map(([name, artifact]) => {
    const went: string[] = [];
    openCardTarget(artifact, (spec) => went.push(`chart:${spec.symbol}`), () => went.push('result'));
    openCardTarget(artifact, null, () => went.push('result'));
    return [name, { symbol: chartSymbolOf(artifact), opens: went }];
  }));

  const panelTypes = [...new Set([...cardTypes, 'unknown_a'])].sort();
  const panelSamples = (type: string): [string, Record<string, unknown> | undefined, Record<string, unknown> | undefined][] => [
    ['bare', { type }, undefined],
    ['sample', CHAT_SAMPLES[type] ?? { type }, undefined],
    ['rows', { type, quotes: [{ symbol: 'A' }], results: [{ symbol: 'A' }] }, undefined],
    ['overviewError', { type, region: 'xx' }, undefined],
    ['withArgs', { type, status: 'failed' }, { target: 'slack:#general', files: ['a.txt'] }],
  ];
  const panels = Object.fromEntries(panelTypes.map((type) => [
    type,
    Object.fromEntries(panelSamples(type).map(([name, artifact, args]) => [name, componentName(artifactPanel(artifact, args))])),
  ]));
  panels['<undefined>'] = { none: componentName(artifactPanel(undefined)) };

  const toolNames = [
    ...sortedKeys(toolDisplay.TOOL_DISPLAY_CONFIG),
    'unknown_tool', 'mcp__acme__get_quote', 'Task', 'BashOutput',
  ];
  const tools: Record<string, unknown> = {};
  for (const name of toolNames) {
    const entry = (toolDisplay.TOOL_DISPLAY_CONFIG as Record<string, { displayName: string; i18nKey: string; icon: unknown }>)[name];
    tools[name] = {
      entry: entry ? { displayName: entry.displayName, i18nKey: entry.i18nKey, icon: iconName(entry.icon) } : null,
      icon: iconName(toolDisplay.getToolIcon(name)),
      displayName: toolDisplay.getDisplayName(name),
      displayNameT: toolDisplay.getDisplayName(name, t),
      preparing: toolDisplay.getPreparingText(name, 2000, t),
      category: toolDisplay.categorizeTool(name, undefined),
      byArgs: TOOL_ARG_SETS.map((args) => {
        const call = args ? { args } : undefined;
        return {
          inProgress: toolDisplay.getInProgressText(name, call, undefined),
          inProgressT: toolDisplay.getInProgressText(name, call, t),
          active: toolDisplay.getActiveLabel(name, call, undefined),
          activeT: toolDisplay.getActiveLabel(name, call, t),
          summary: toolDisplay.getCompletedSummary(name, call, undefined),
          summaryT: toolDisplay.getCompletedSummary(name, call, t),
          rowTitle: toolDisplay.getCompletedRowTitle(name, call, undefined),
          rowTitleT: toolDisplay.getCompletedRowTitle(name, call, t),
          icon: iconName(toolDisplay.getToolIcon(name, args)),
        };
      }),
    };
  }
  const userDataPaths = [
    ...Object.entries(USER_DATA_FILES).flatMap(([dir, files]) => files.map((file) => `/home/workspace/${dir}/${file}`)),
    '/home/workspace/.agents/user/automations/morning.json',
  ];
  const userData = Object.fromEntries(userDataPaths.flatMap((filePath) => ['Read', 'Write'].map((tool) => [
    `${tool} ${filePath}`,
    {
      displayName: toolDisplay.getDisplayName(tool, undefined, { file_path: filePath }),
      displayNameT: toolDisplay.getDisplayName(tool, t, { file_path: filePath }),
      rowTitle: toolDisplay.getCompletedRowTitle(tool, { args: { file_path: filePath } }),
      icon: iconName(toolDisplay.getToolIcon(tool, { file_path: filePath })),
    },
  ])));

  const foldRoles = Object.fromEntries(cardTypes.map((type) => {
    const message = {
      id: 'a0', role: 'assistant', content: 'Done.', contentType: 'text',
      contentSegments: [{ type: 'tool_call', toolCallId: 't1', order: 0 }, { type: 'text', content: 'Done.', order: 1 }],
      reasoningProcesses: {},
      toolCallProcesses: {
        t1: {
          toolName: 'some_tool',
          toolCall: { id: 't1', name: 'some_tool', args: {} },
          toolCallResult: { artifact: CHAT_SAMPLES[type] ?? { type } },
          order: 0,
        },
      },
    } as unknown as Parameters<typeof projectMessageContent>[0];
    const projection = projectMessageContent(message);
    const block = projection.blocks.find((b) => b.type === 'compact_artifact');
    return [type, block ? projection.roles.get(block.key) ?? null : '<no card>'];
  }));

  const widthTools = ['some_tool', 'Read', 'Task', 'task'];
  const widthTypes: (string | undefined)[] = [...panelTypes, undefined];
  const widths: Record<string, number> = { '<no record>': detailPanelWidth(null) };
  for (const type of widthTypes) {
    for (const toolName of widthTools) {
      const record = { toolName, toolCallResult: type ? { artifact: { type } } : {} } as unknown as Parameters<typeof detailPanelWidth>[0];
      widths[`${String(type)} ${toolName}`] = detailPanelWidth(record);
    }
  }

  // Each card and panel as drawn from its sample, at a fixed time.
  const drawnCards: Record<string, string> = {};
  const drawnPanels: Record<string, string> = {};
  vi.useFakeTimers({ toFake: ['Date'], now: CHAT_NOW });
  try {
    for (const type of cardTypes) {
      const Card = INLINE_ARTIFACT_MAP[type];
      const artifact = CHAT_SAMPLES[type] ?? { type };
      try {
        const { container } = render(withShell(createElement(CardColumn, null, createElement(Card, { artifact, onClick: () => {} })), '/chat/t/t1'));
        drawnCards[type] = stableIds(container.innerHTML);
      } catch (error) {
        drawnCards[type] = `<threw ${(error as Error).message}>`;
      }
      cleanup();
      const Panel = artifactPanel(artifact);
      if (!Panel) continue;
      try {
        const { container } = render(withShell(createElement(TermPanel, null, createElement(Panel, { data: artifact })), '/chat/t/t1'));
        drawnPanels[type] = stableIds(container.innerHTML);
      } catch (error) {
        drawnPanels[type] = `<threw ${(error as Error).message}>`;
      }
      cleanup();
    }
  } finally {
    vi.useRealTimers();
  }

  return { cards, toolGates, ready, charts, panels, tools, userData, foldRoles, widths, drawnCards, drawnPanels };
}

async function pluginsTables() {
  const { ToolAccessSwitches, ToolBindingControl } = await import('@/pages/Plugins/components/ToolAccess');
  const { Brokerages } = await import('@/pages/Plugins/components/Brokerages');
  const switches: Record<string, string> = {};
  const modeSets: (string[] | undefined)[] = [['live', 'paper', 'staged'], ['paper'], ['staged', 'live'], [], undefined];
  for (const level of [undefined, 'no_trading', 'approve_each', 'plan_first', 'autonomous']) {
    for (const modes of modeSets) {
      for (const approval of [undefined, { live: true, paper: false, staged: true }]) {
        const catalog = { binding_preset: null, order_approval: approval, trading_permission: level };
        const { container } = render(withShell(createElement(ToolAccessSwitches, {
          catalog: catalog as never,
          orderModes: modes as never,
          busy: false,
          onPatch: () => {},
        }), '/plugins'));
        switches[`level=${String(level)} modes=${modes ? modes.join(',') : 'none'} approval=${approval ? 'set' : 'unset'}`] = stableIds(container.innerHTML);
        cleanup();
      }
    }
  }
  const badges: Record<string, string> = {};
  for (const mode of [undefined, 'live', 'paper', 'staged']) {
    for (const approval of [false, true]) {
      const tool = {
        name: 'some_tool',
        description: '',
        input_schema: {},
        binding: 'direct',
        binding_source: 'group',
        approval,
        ...(mode ? { order: { mode } } : {}),
      };
      const { container } = render(withShell(createElement(ToolBindingControl, {
        tool: tool as never,
        busy: false,
        onPatch: () => {},
      }), '/plugins'));
      badges[`mode=${String(mode)} approval=${approval}`] = stableIds(container.innerHTML);
      cleanup();
    }
  }
  const aside: Record<string, string> = {};
  settingsProbe.on = true;
  try {
    for (const level of [undefined, 'approve_each', 'autonomous']) {
      for (const allowed of [true, false]) {
        settingsProbe.tradingLevel = level;
        settingsProbe.tradingAllowed = allowed;
        const { container } = render(withShell(createElement(Brokerages), '/plugins?section=brokerages'));
        await flush();
        aside[`level=${String(level)} allowed=${allowed}`] = stableIds(container.querySelector('.accounts-aside')?.innerHTML ?? '<none>');
        cleanup();
      }
    }
  } finally {
    settingsProbe.on = false;
    settingsProbe.tradingLevel = undefined;
    settingsProbe.tradingAllowed = true;
  }
  return { switches, badges, aside };
}
