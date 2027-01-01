import { beforeAll, describe, it, expect, vi } from 'vitest';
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

// What the features request answered, as the app keeps it, put in every query
// client the dump makes: the main dump runs against a server that runs
// finance, and a second pass against one that runs no pack.
const featuresProbe = vi.hoisted(() => ({ key: null as null | readonly unknown[], answer: undefined as unknown }));
vi.mock('@tanstack/react-query', async (importOriginal) => {
  const original = await importOriginal<typeof import('@tanstack/react-query')>();
  class SeededClient extends original.QueryClient {
    constructor(config?: ConstructorParameters<typeof original.QueryClient>[0]) {
      super(config);
      if (featuresProbe.key && featuresProbe.answer !== undefined) this.setQueryData(featuresProbe.key, featuresProbe.answer);
    }
  }
  return { ...original, QueryClient: SeededClient };
});

/** The features request answered with `packs`, read through the app's own query. */
async function answerFeatures(packs: string[]): Promise<void> {
  const { api } = await import('@/api/client');
  const { featuresQuery } = await import('@/hooks/useFeatures');
  featuresProbe.answer = undefined;
  const spy = vi.spyOn(api, 'get').mockResolvedValueOnce({ data: { features: [], packs }, status: 200, headers: {} } as never);
  try {
    featuresProbe.answer = await new QueryClient().fetchQuery(featuresQuery);
    featuresProbe.key = featuresQuery.queryKey;
  } finally {
    spy.mockRestore();
  }
}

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
  return { lazyWithMotion: stub('motion'), preloadableLazy: stub('plain'), lazyView: () => () => null, useViewLoaded: () => false };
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
vi.mock('@/components/ClaudeSignInRetired/ClaudeSignInRetired', nothing);
vi.mock('@/components/ui/ContextOverflowPill', () => ({ ContextOverflowPill: () => null }));
vi.mock('@/components/PageLoading/PageLoading', () => ({ default: () => null }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/hooks/useSyncUserLocale', () => ({ useSyncUserLocale: () => {} }));
// A preference reset's requests, kept while `on`, each answered as the probe says.
const resetProbe = vi.hoisted(() => ({
  on: false,
  row: null as unknown,
  /** How many save-back tries fail before one lands; Infinity for every one. */
  failures: 0,
  calls: [] as unknown[],
}));
vi.mock('@/lib/preferencesChannel', () => ({
  usePreferencesSync: () => {},
  announcePreferencesChanged: () => {
    if (resetProbe.on) resetProbe.calls.push('announce');
  },
}));
vi.mock('@/api/user', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/api/user')>();
  return {
    ...original,
    getPreferences: (...args: Parameters<typeof original.getPreferences>) => {
      if (!resetProbe.on) return original.getPreferences(...args);
      resetProbe.calls.push('get');
      return Promise.resolve(resetProbe.row);
    },
    clearPreferences: (...args: Parameters<typeof original.clearPreferences>) => {
      if (!resetProbe.on) return original.clearPreferences(...args);
      resetProbe.calls.push('clear');
      return Promise.resolve({ cleared: true });
    },
    updatePreferences: (...args: Parameters<typeof original.updatePreferences>) => {
      if (!resetProbe.on) return original.updatePreferences(...args);
      resetProbe.calls.push({ update: args[0] });
      if (resetProbe.failures > 0) {
        resetProbe.failures -= 1;
        return Promise.reject(new Error('save back failed'));
      }
      return Promise.resolve({});
    },
  };
});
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
// The palette's rows start new work for real while they are read; the menu
// commands have no workspace and do nothing.
vi.mock('@/components/CommandPalette/newWork', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/components/CommandPalette/newWork')>();
  return {
    ...original,
    usePlace: () => (paletteProbe.on ? original.usePlace() : { pending: false, workspaceId: undefined }),
    useNewThread: (id: string | undefined) => (paletteProbe.on ? original.useNewThread(id) : () => {}),
  };
});
// The palette's sources, answered from fixed data while `on`.
const paletteProbe = vi.hoisted(() => ({
  on: false,
  copied: [] as string[],
  hits(query: string) {
    const q = query.trim().toUpperCase();
    if (!/AAPL|APPLE|APLE/.test(q)) return [];
    return [
      { symbol: 'AAPL', name: 'Apple Inc.', exchangeShortName: 'NASDAQ', match: q === 'AAPL' ? 'exact' : 'name_word' },
      { symbol: 'APLE', name: 'Apple Hospitality REIT', exchangeShortName: 'NYSE', match: q === 'APLE' ? 'exact' : 'other' },
    ];
  },
  quotes: {
    AAPL: { symbol: 'AAPL', name: 'Apple Inc.', price: 201.5, change: 2.25, change_percent: 1.13, previous_close: 199.25 },
    APLE: { symbol: 'APLE', name: 'Apple Hospitality REIT', price: 14.1, change: -0.12, change_percent: -0.84, previous_close: 14.22 },
    MSFT: { symbol: 'MSFT', name: 'Microsoft Corporation', price: 410, change: 0, change_percent: 0, previous_close: 410 },
  } as Record<string, Record<string, unknown>>,
}));
vi.mock('@/hooks/useSymbolSearch', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/hooks/useSymbolSearch')>();
  return {
    ...original,
    useSymbolSearch: (...args: Parameters<typeof original.useSymbolSearch>) =>
      paletteProbe.on
        ? { hits: args[2]?.enabled === false ? [] : paletteProbe.hits(args[0]), loading: false }
        : original.useSymbolSearch(...args),
  };
});
// The automations page's quotes, answered from fixed data while `on`, by the
// key the quote layer files each under.
const automationProbe = vi.hoisted(() => ({
  on: false,
  quotes: {
    AAPL: { symbol: 'AAPL', price: 240, previous_close: 236, open: 238 },
    GSPC: { symbol: 'GSPC', price: 5500, previous_close: 5560, open: 5590 },
    NVDA: { symbol: 'NVDA', price: 182.42, previous_close: 179.53, open: 180.1 },
  } as Record<string, Record<string, unknown>>,
}));
vi.mock('@/lib/quotes', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/quotes')>();
  const fixed = (symbol: string, isIndex?: boolean) => automationProbe.quotes[original.quoteKey(symbol, isIndex)];
  return {
    ...original,
    useQuotes: (...args: Parameters<typeof original.useQuotes>) =>
      paletteProbe.on
        ? {
            quotes: Object.fromEntries(
              args[0].flatMap((symbol) => (paletteProbe.quotes[symbol] ? [[original.quoteKey(symbol), paletteProbe.quotes[symbol]]] : [])),
            ),
          }
        : automationProbe.on
          ? {
              quotes: Object.fromEntries(args[0].map((symbol) => [original.quoteKey(symbol, args[1]?.isIndex), fixed(symbol, args[1]?.isIndex)])),
              pending: {},
              isLoading: false,
              isFetching: false,
              refetch: () => {},
            }
          : original.useQuotes(...args),
    useQuote: (...args: Parameters<typeof original.useQuote>) =>
      automationProbe.on
        ? { quote: args[0] ? fixed(args[0], args[1]?.isIndex) : undefined, isLoading: false, isFetching: false, refetch: () => {} }
        : original.useQuote(...args),
  };
});
vi.mock('@/api/search', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/api/search')>();
  return {
    ...original,
    searchConversations: (...args: Parameters<typeof original.searchConversations>) =>
      paletteProbe.on ? Promise.resolve(paletteAnswer(args[0])) : original.searchConversations(...args),
    getSearchPreview: (...args: Parameters<typeof original.getSearchPreview>) =>
      paletteProbe.on ? Promise.resolve(palettePreview(args[0].threadId, args[0].turnIndex)) : original.getSearchPreview(...args),
  };
});
vi.mock('@/lib/clipboard', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/clipboard')>();
  return {
    ...original,
    copyText: (text: string) => {
      if (!paletteProbe.on) return original.copyText(text);
      paletteProbe.copied.push(text);
      return Promise.resolve();
    },
  };
});
const onboardingProbe = vi.hoisted(() => ({ desktop: undefined as boolean | undefined }));
// The desktop shell as the menu bar page and the Desktop settings panel meet
// it, only while `on`: every helper they call that sends to the shell is kept
// in order, and the shell's side answers from `view`.
const menubarProbe = vi.hoisted(() => ({
  on: false,
  view: null as null | Record<string, unknown>,
  calls: [] as unknown[],
  trayRefresh: null as null | (() => void),
  signedIn: true,
  fetched: [] as string[],
}));
vi.mock('@/lib/desktop', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/desktop')>();
  const mod: Record<string, unknown> = {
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
  const clone = () => JSON.parse(JSON.stringify(menubarProbe.view)) as unknown;
  const answers: Record<string, (...args: never[]) => unknown> = {
    canDesktopSettings: () => true,
    canSetTrayItems: () => true,
    getDesktopSettings: () => Promise.resolve(clone()),
    setDesktopSettings: (patch: Record<string, unknown>) => {
      const view = menubarProbe.view as Record<string, unknown>;
      for (const [key, value] of Object.entries(patch)) {
        view[key] = value && typeof value === 'object' && !Array.isArray(value) ? { ...(view[key] as object), ...value } : value;
      }
      return Promise.resolve(clone());
    },
    onDesktopSettings: () => () => {},
    onTrayRefresh: (callback: () => void) => {
      menubarProbe.trayRefresh = callback;
      return () => {
        if (menubarProbe.trayRefresh === callback) menubarProbe.trayRefresh = null;
      };
    },
  };
  const jsonable = (value: unknown): unknown => (typeof value === 'function' ? '[function]' : value === undefined ? '[undefined]' : value);
  for (const [name, fn] of Object.entries(mod)) {
    if (typeof fn !== 'function') continue;
    mod[name] = (...args: never[]) => {
      if (!menubarProbe.on) return (fn as (...a: never[]) => unknown)(...args);
      // What a surface asks of the bridge (can, is) depends on how often it renders, not on what it sends.
      if (!/^(can|is)[A-Z]/.test(name)) menubarProbe.calls.push({ call: name, args: args.map(jsonable) });
      const answer = answers[name];
      return answer ? answer(...args) : (fn as (...a: never[]) => unknown)(...args);
    };
  }
  return mod;
});
vi.mock('@/contexts/AuthContext', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/contexts/AuthContext')>();
  return {
    ...original,
    useAuth: () =>
      menubarProbe.on
        ? ({ isLoggedIn: menubarProbe.signedIn, userId: menubarProbe.signedIn ? 'u1' : null } as unknown as ReturnType<typeof original.useAuth>)
        : original.useAuth(),
  };
});
// The user feed and the notifier are the page's own and read no table; drawn as nothing while `on`.
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/threadLifecycle/ThreadLifecycleFeed')>();
  const { createElement: h } = await import('react');
  return { ...original, ThreadLifecycleFeed: () => (menubarProbe.on ? null : h(original.ThreadLifecycleFeed)) };
});
vi.mock('@/lib/desktopNotifications/DesktopNotifier', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/lib/desktopNotifications/DesktopNotifier')>();
  const { createElement: h } = await import('react');
  return { ...original, DesktopNotifier: () => (menubarProbe.on ? null : h(original.DesktopNotifier)) };
});
// No socket in a test: the rows poll as they do where the deployment has none.
vi.mock('@/pages/MarketView/hooks/useMarketDataWS', async (importOriginal) => {
  const original = await importOriginal<typeof import('@/pages/MarketView/hooks/useMarketDataWS')>();
  const idle = {
    prices: new Map(), connectionStatus: 'disabled' as const, dataLevel: null, langalphaDataEnabled: false,
    subscribe: () => {}, unsubscribe: () => {},
  };
  return { ...original, default: () => (menubarProbe.on ? idle : original.default()) };
});

// The file panel, drawn with its workspace and browser read from the probe
// and the props its strip and tree are drawn from kept, only while `on`.
const panelProbe = vi.hoisted(() => ({
  on: false,
  browser: false,
  strip: null as null | Record<string, unknown>,
  tree: null as null | Record<string, unknown>,
  posted: [] as { url: string; body: unknown }[],
}));
vi.mock('@/hooks/useWorkspace', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/hooks/useWorkspace')>();
  return {
    ...orig,
    useWorkspace: (...args: Parameters<typeof orig.useWorkspace>) =>
      (panelProbe.on ? { data: { status: 'running', name: 'ws', computer_id: 'c1' } } : orig.useWorkspace(...args)) as ReturnType<typeof orig.useWorkspace>,
  };
});
vi.mock('@/pages/ChatAgent/hooks/useBrowserHere', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/hooks/useBrowserHere')>();
  return {
    ...orig,
    useBrowserHere: (...args: Parameters<typeof orig.useBrowserHere>) => (panelProbe.on ? panelProbe.browser : orig.useBrowserHere(...args)),
  };
});
vi.mock('@/pages/ChatAgent/components/filePanel/useBrowserView', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/components/filePanel/useBrowserView')>();
  return { ...orig, useBrowserView: (...args: Parameters<typeof orig.useBrowserView>) => (panelProbe.on ? undefined : orig.useBrowserView(...args)) };
});
vi.mock('@/pages/ChatAgent/components/filePanel/TabStrip', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/components/filePanel/TabStrip')>();
  const { createElement: h } = await import('react');
  return {
    ...orig,
    TabStrip: (props: Parameters<typeof orig.TabStrip>[0]) => {
      if (panelProbe.on) panelProbe.strip = props as unknown as Record<string, unknown>;
      return h(orig.TabStrip, props);
    },
  };
});
vi.mock('@/pages/ChatAgent/components/filePanel/TreeColumn', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/components/filePanel/TreeColumn')>();
  const { createElement: h } = await import('react');
  return {
    ...orig,
    TreeColumn: (props: Parameters<typeof orig.TreeColumn>[0]) => {
      if (panelProbe.on) panelProbe.tree = props as unknown as Record<string, unknown>;
      return h(orig.TreeColumn, props);
    },
  };
});
vi.mock('@/pages/ChatAgent/utils/api/transport', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/utils/api/transport')>();
  return {
    ...orig,
    postSSEStream: (url: string, body: unknown, ...rest: unknown[]) => {
      if (!panelProbe.on) return (orig.postSSEStream as (...a: unknown[]) => unknown)(url, body, ...rest);
      panelProbe.posted.push({ url, body });
      return Promise.resolve({ disconnected: false });
    },
  };
});

const ALL_FEATURES = ['org_library', 'drive'].map((key) => ({ key, enabled: true }));

/** Every path a shell route is drawn at today, plus addresses no route takes. */
const PROBE_PATHS = [
  '/', '/dashboard', '/chat', '/chat/t/t1/k1', '/chat/t/t1', '/chat/w1', '/market', '/automations',
  '/orders', '/knowledge', '/library', '/drive', '/plugins', '/connectors', '/settings', '/news/n1', '/nonexistent',
];
const PROBE_SEGMENTS = [
  '', 'dashboard', 'chat', 'market', 'news', 'automations', 'orders', 'knowledge', 'library', 'drive', 'plugins',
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
  if (named === 'opening') {
    // Read at run time from the packs the features read offers.
    const { openingPathFor } = await import('@/lib/appRoutes');
    const { offeredPacks } = await import('@/packs/offered');
    return openingPathFor(offeredPacks((featuresProbe.answer as { packs?: string[] } | undefined)?.packs));
  }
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
  const names = [...folders(path.join(SRC, 'locales')), ...packs].filter((ns) => !/^[+=]/.test(ns) && ns !== '__tests__');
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

async function shellTables(): Promise<Record<string, unknown>> {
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
    featureRouteOff: (routes['/knowledge features=off'] as { landedAt: string }).landedAt,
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

  expect(Object.keys(routes).length).toBe(PROBE_PATHS.length * 2);
  return { routes, warmOrder, preloads, sections, routePaths, navItems, drawn, pageDrafts, menu, opening };
}

describe.skipIf(!DUMP)('registry dump', () => {
  beforeAll(() => answerFeatures(['finance']));

  it('writes the shell tables', async () => {
    Object.assign(shellDump, await shellTables());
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

  it('writes the file panel tables', async () => {
    laterDump.filePanel = await filePanelTables();
    expect(Object.keys(laterDump)).toHaveLength(5);
  });

  it('writes the message block and comment anchor tables', async () => {
    laterDump.blocks = await blockTables();
    laterDump.commentAnchors = await commentAnchorTables();
    expect(Object.keys(laterDump)).toHaveLength(7);
  });

  it('writes the status panel, tray and wakeup tables', async () => {
    laterDump.status = await statusTables();
    expect(Object.keys(laterDump)).toHaveLength(8);
  });

  it('writes the approval cards, page actions and what a preference reset keeps', async () => {
    laterDump.approvals = await approvalTables();
    laterDump.pageActions = await pageActionTables();
    laterDump.preferenceReset = await preferenceResetTables();
    expect(Object.keys(laterDump)).toHaveLength(11);
  }, 30_000);

  it('writes the command palette tables', async () => {
    laterDump.palette = await paletteTables();
    expect(Object.keys(laterDump)).toHaveLength(12);
  }, 180_000);

  it('writes the desktop menu bar page, its tray lines and the Desktop settings panel', async () => {
    laterDump.menubar = await menubarTables();
    expect(Object.keys(laterDump)).toHaveLength(13);
  }, 120_000);

  it('writes the automations page, its chat cards and the intro scenes that draw them', async () => {
    laterDump.automations = await automationTables();
    expect(Object.keys(laterDump)).toHaveLength(14);
  }, 300_000);

  it('writes the app bridge: its scopes, methods, answers, streams, opens and consent', async () => {
    laterDump.bridge = await bridgeTables();
    expect(Object.keys(laterDump)).toHaveLength(15);
  }, 300_000);

  it('writes the copy a build with no pack words its own way, the loading screen, and the feedback categories', async () => {
    laterDump.copy = await copyTables();
    expect(Object.keys(laterDump)).toHaveLength(16);
  });

  it('writes every string as a person reads it', async () => {
    laterDump.rendered = await renderedCopy();
    expect(Object.keys(laterDump)).toHaveLength(17);
  });

  // The same bundle against a server that runs no pack, in a file of its own
  // beside the dump: what a pack offers is gone, what draws stored data stays.
  it('writes the tables again with a server that runs no pack', async () => {
    await answerFeatures([]);
    try {
      const noPacks = {
        ...(await shellTables()),
        settings: await settingsTables(),
        plugins: await pluginsTables(),
        chat: await chatTables(),
        status: await statusTables(),
        pageActions: await pageActionTables(),
        palette: await paletteTables(),
        menubar: await menubarTables(),
        automations: await automationTables(),
        bridge: await bridgeTables(),
        // The file panel's own tables draw stored tabs (a chart among them),
        // which stay whatever the server runs; what it offers is its launchers.
        filePanel: await offeredTables([]),
      };
      writeFileSync(DUMP!.replace(/\.json$/, '.noPacks.json'), `${JSON.stringify(noPacks, null, 2)}\n`);
    } finally {
      await answerFeatures(['finance']);
    }
  }, 900_000);

  // Last, since reading the deployments' filters loads the registry afresh per host mode.
  it('writes the onboarding tables', async () => {
    const onboarding = await onboardingTables();
    const { filePanel, ...earlier } = laterDump;
    const dump = { ...shellDump, ...earlier, onboarding, filePanel };
    writeFileSync(DUMP!, `${JSON.stringify(dump, null, 2)}\n`);
    expect(Object.keys(laterDump)).toHaveLength(17);
  });
});

// --- The file panel: how this build opens, names and stores its tabs. ---

type TabsApi = import('@/pages/ChatAgent/components/filePanel/useFileTabs').FileTabsApi;
type Tab = TabsApi['tabs'][number];

const PANEL_WS = '11111111-2222-4333-8444-555555555555';
const OTHER_WS = '66666666-7777-4888-8999-aaaaaaaaaaaa';

/** One open per sample tab, as this build's strip opens it. */
const TAB_SAMPLES: Record<string, (tabs: TabsApi) => void> = {
  file: (tabs) => tabs.openFile('notes.md', { pin: true }),
  filePreview: (tabs) => tabs.openFile('docs/a.md'),
  memory: (tabs) => tabs.openMemory(),
  status: (tabs) => tabs.openStatus(),
  browser: (tabs) => tabs.openBrowser(),
  preview: (tabs) => tabs.openPreview({ port: 3000, title: 'App', path: '/timeline.html', command: 'npm run dev' }),
  previewBare: (tabs) => tabs.openPreview({ port: 5173 }),
  chartAAPL: (tabs) => tabs.openTab('chart', { symbol: 'AAPL' }),
  chartMSFT: (tabs) => tabs.openTab('chart', { symbol: 'MSFT', timeframe: '1day' }),
  chartAAPLHour: (tabs) => tabs.openTab('chart', { symbol: 'aapl', timeframe: '1hour' }),
  chartAAPLWeek: (tabs) => tabs.openTab('chart', { symbol: 'AAPL', timeframe: '1week' }),
  chartWorkspace: (tabs) => tabs.openTab('chart', { symbol: 'NVDA', timeframe: '1day', workspaceId: OTHER_WS }),
  chartVenue: (tabs) => tabs.openTab('chart', { symbol: '600519.SH', timeframe: 'bogus' }),
  chartNotTicker: (tabs) => tabs.openTab('chart', { symbol: 'not a ticker!!' }),
  drive: (tabs) => tabs.openDrive({ loc: { dir: 'reports' }, pin: true }),
  driveFile: (tabs) => tabs.openDrive({ loc: { file: 'memo.md', tab: 'record' } }),
  tool: (tabs) => tabs.openTool({ toolCallId: 'tc1' }),
  tool2: (tabs) => tabs.openTool({ toolCallId: 'tc2' }),
  sources: (tabs) => tabs.openSources('m1'),
};

/**
 * A tab as the strip holds it, its body spelled the same whichever way the
 * build carries it: a pack's tab as its kind and the fields of its spec, where
 * its `kind` stands.
 */
function tabShape(tab: object): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const body = tab as Record<string, unknown>;
  for (const [key, value] of Object.entries(body)) {
    if (body.kind === 'pack' && key === 'packKind') continue;
    if (body.kind === 'pack' && key === 'spec') continue;
    if (body.kind === 'pack' && key === 'kind') Object.assign(out, { kind: body.packKind }, body.spec as object);
    else out[key] = value;
  }
  return out;
}

/** Switches a chart tab's symbol, as its header's ticker does. */
function retargetSample(tabs: TabsApi, id: string, symbol: string, chartTicker: (s: string) => string | null): void {
  const tab = tabs.tabs.find((t) => t.id === id);
  const ticker = chartTicker(symbol);
  if (tab?.kind === 'pack' && ticker) tabs.retargetTab(id, 'chart', { ...tab.spec, symbol: ticker });
}

/** Asks of each kind the chat lands on the panel, by name. */
function targetSamples(): Record<string, Record<string, unknown>> {
  return {
    filePath: { kind: 'file', path: 'notes.md', location: null, pin: false, seq: 1 },
    filePin: { kind: 'file', path: 'notes.md', pin: true, seq: 2 },
    fileComment: { kind: 'file', path: 'page.html', comment: 'c1', seq: 3 },
    dir: { kind: 'file', dir: 'reports', seq: 4 },
    dirAndPath: { kind: 'file', dir: 'reports', path: 'reports/q1.md', seq: 5 },
    preview: { kind: 'preview', port: 3000, title: 'App', seq: 6 },
    chart: { kind: 'pack', packKind: 'chart', ask: { symbol: 'GOOGL', timeframe: '1day' }, seq: 7 },
    chartBare: { kind: 'pack', packKind: 'chart', ask: { symbol: 'GOOGL' }, seq: 8 },
    chartComment: { kind: 'pack', packKind: 'chart', ask: { symbol: 'GOOGL', timeframe: '1hour', comment: 'c9' }, seq: 9 },
    chartWorkspace: { kind: 'pack', packKind: 'chart', ask: { symbol: 'nvda', timeframe: '1week', workspaceId: OTHER_WS }, seq: 10 },
    chartNotTicker: { kind: 'pack', packKind: 'chart', ask: { symbol: '??' }, seq: 11 },
    drive: { kind: 'drive', loc: { dir: 'reports' }, pin: true, seq: 12 },
    tool: { kind: 'tool', toolCallId: 'tc1', seq: 13 },
    sources: { kind: 'sources', messageId: 'm1', seq: 14 },
    memory: { kind: 'memory', key: 'profile.md', tier: 'user', seq: 15 },
    status: { kind: 'status', seq: 17 },
    browserFront: { kind: 'browser', front: true, seq: 18 },
    browserBeside: { kind: 'browser', front: false, seq: 19 },
  };
}

/** What a send carries for the charts beside the composer, through this build's send path. */
async function sendSamples(): Promise<Record<string, unknown>> {
  const { useRegisterChartView } = await import('@/components/chart/chartComposer');
  const { PackChatProviders } = await import('@/pages/ChatAgent/components/chatView/packProviders');
  const { createSendContext } = await import('@/pages/ChatAgent/components/chatView/sendContext');
  const { hostSendParts } = await import('@/pages/ChatAgent/components/chatView/hostSendParts');
  const { sendChatMessageStream, sendRetryStream } = await import('@/pages/ChatAgent/utils/api/messages');
  const view = { symbol: 'NVDA', interval: '1day', from: 1784000000, to: 1784140000, visible_bars: 120 };
  const out: Record<string, unknown> = {};
  function Chart({ shows }: { shows: unknown }) {
    useRegisterChartView(() => shows as never);
    return null;
  }
  for (const [name, views] of Object.entries({ none: [] as unknown[], one: [view], two: [view, { ...view, symbol: 'AAPL' }] })) {
    for (const watching of [false, true]) {
      const sendContext = createSendContext();
      render(createElement(PackChatProviders, { composer: { current: null }, sendContext }, ...views.map((shows, i) => createElement(Chart, { key: i, shows }))));
      await flush();
      const parts = hostSendParts(watching, [], sendContext.collect());
      cleanup();
      panelProbe.posted = [];
      await sendChatMessageStream('hi', 'ws', 't1', { additionalContext: parts.contexts.length ? parts.contexts : null, ...parts.options, requestKey: 'k1' });
      await sendRetryStream('ws', 't1', () => {}, null, null, null, null, null, 'k2', 'run-1', null, false, parts.options.packContext ?? null);
      out[`${name} watching=${watching}`] = panelProbe.posted.map(({ url, body }) => `${url} ${JSON.stringify(body)}`);
    }
  }
  return out;
}

/** The launchers and onboarding a set of server packs is offered, read from their registries. */
async function offeredTables(packs: string[]) {
  const { offeredPacks } = await import('@/packs/offered');
  const { liveViewsFor } = await import('@/pages/ChatAgent/components/filePanel/tabKinds');
  const { welcomeFor } = await import('@/pages/Onboarding/registry/welcome');
  const { deployedIntrosFor, deployedTasksFor, announcementsFor } = await import('@/pages/Onboarding/registry');
  const offered = offeredPacks(packs);
  return {
    launchers: liveViewsFor(offered).map((view) => ('base' in view ? view.base : view.pack.key)),
    welcome: welcomeFor(offered) !== null,
    intros: deployedIntrosFor(offered).map(({ id }) => id),
    tasks: deployedTasksFor(offered).map(({ id }) => id),
    announcements: announcementsFor(offered).map(({ key }) => key),
  };
}

async function filePanelTables() {
  const { renderHook } = await import('@testing-library/react');
  const { useFileTabs, threadTabsStorageKey } = await import('@/pages/ChatAgent/components/filePanel/useFileTabs');
  const { lastChartStorageKey, chartTicker } = await import('@/packs/finance/chat/chartTabKind');
  const { panelWidthFor, panelWidthKind } = await import('@/pages/ChatAgent/components/filePanel/panelWidths');
  const { usePanelTarget } = await import('@/pages/ChatAgent/components/filePanel/usePanelTarget');
  const { userLocalStorage } = await import('@/lib/userStorage');
  const { default: FilePanel } = await import('@/pages/ChatAgent/components/FilePanel');
  const shapes = (tabs: readonly Tab[]) => tabs.map(tabShape);
  let thread = 0;

  // Each sample on a strip of its own: what is stored, and what a reload brings back.
  const stored: Record<string, unknown> = {};
  for (const [name, open] of Object.entries(TAB_SAMPLES)) {
    const threadId = `dump-${(thread += 1)}`;
    const first = renderHook(() => useFileTabs(PANEL_WS, threadId));
    act(() => open(first.result.current));
    const live = shapes(first.result.current.tabs);
    first.unmount();
    const json = userLocalStorage.getItem(threadTabsStorageKey(PANEL_WS, threadId));
    const again = renderHook(() => useFileTabs(PANEL_WS, threadId));
    stored[name] = { live, json, restored: shapes(again.result.current.tabs), active: again.result.current.activeTab.id };
    again.unmount();
  }

  // Strips written by this build and earlier ones, read back and written again.
  const legacy: Record<string, string> = {
    bareFile: '{"tabs":[{"path":"old.md"}],"active":0}',
    chart: '{"tabs":[{"kind":"chart","symbol":"AAPL","timeframe":"1hour"}],"active":0}',
    chartWorkspace: `{"tabs":[{"kind":"chart","symbol":"NVDA","timeframe":"1day","workspaceId":"${OTHER_WS}"}],"active":0}`,
    chartExtraKeys: '{"tabs":[{"kind":"chart","timeframe":"1week","symbol":"msft","extra":1,"workspaceId":"nope"}],"active":0}',
    chartBadTimeframe: '{"tabs":[{"kind":"chart","symbol":"AAPL","timeframe":"7years"}],"active":0}',
    chartNoTimeframe: '{"tabs":[{"kind":"chart","symbol":"AAPL"}],"active":0}',
    chartNotTicker: '{"tabs":[{"kind":"file","path":"a.md"},{"kind":"chart","symbol":"???"},{"kind":"memo"}],"active":1}',
    chartNumber: '{"tabs":[{"kind":"chart","symbol":42,"timeframe":"1day"},{"kind":"settings"}],"active":0}',
    unknownKind: '{"tabs":[{"kind":"file","path":"a.md"},{"kind":"widget","id":"w1"},{"kind":"memory"}],"active":1}',
    unknownKindActiveFirst: '{"tabs":[{"kind":"widget"},{"kind":"file","path":"a.md"}],"active":0}',
    onlyUnknown: '{"tabs":[{"kind":"widget"}],"active":0}',
    storedTool: '{"tabs":[{"kind":"tool","toolCallId":"tc1","preview":true},{"kind":"settings"}],"active":0}',
    parked: '{"tabs":[{"kind":"chart","symbol":"AAPL","timeframe":"1day"},{"kind":"browser"}],"active":-1}',
    mixed: `{"tabs":[{"kind":"file","path":"a.md","preview":true},{"kind":"chart","symbol":"TSLA","timeframe":"5min"},{"kind":"drive","loc":{"dir":"x"},"preview":false},{"kind":"preview","port":3001,"title":"T"},{"kind":"chart","symbol":"BRK.B","timeframe":"1month","workspaceId":"${OTHER_WS}"}],"active":4}`,
  };
  const legacyRead: Record<string, unknown> = {};
  for (const [name, json] of Object.entries(legacy)) {
    const threadId = `legacy-${name}`;
    const key = threadTabsStorageKey(PANEL_WS, threadId);
    userLocalStorage.setItem(key, json);
    const { result, unmount } = renderHook(() => useFileTabs(PANEL_WS, threadId));
    legacyRead[name] = {
      restored: shapes(result.current.tabs),
      active: result.current.activeTab.id,
      written: userLocalStorage.getItem(key),
    };
    unmount();
  }

  // Whether an open of B lands on the tab A holds, A kept so no loan decides it.
  const names = Object.keys(TAB_SAMPLES);
  const matches: Record<string, string> = {};
  for (const a of names) {
    let row = '';
    for (const b of names) {
      const { result, unmount } = renderHook(() => useFileTabs(PANEL_WS, null, { persist: false }));
      act(() => TAB_SAMPLES[a](result.current));
      const held = result.current.activeTab.id;
      act(() => result.current.pinTab(held));
      const before = result.current.tabs.length;
      act(() => TAB_SAMPLES[b](result.current));
      const after = result.current.tabs;
      row += after.length === before && result.current.activeTab.id === held ? '1' : after.length === before ? '~' : '0';
      unmount();
    }
    matches[a] = row;
  }

  // A chart switched to another symbol: in place, and folded into the tab that already shows it.
  const retargets: Record<string, unknown> = {};
  {
    const { result, unmount } = renderHook(() => useFileTabs(PANEL_WS, 'retarget'));
    act(() => TAB_SAMPLES.chartWorkspace(result.current));
    act(() => TAB_SAMPLES.chartMSFT(result.current));
    const msft = result.current.activeTab.id;
    act(() => retargetSample(result.current, msft, 'tsla', chartTicker));
    const backOf = () => { const back = result.current.historyTarget(result.current.activeTab.id, 'back'); return back && tabShape(back); };
    retargets.inPlace = { tabs: shapes(result.current.tabs), active: result.current.activeTab.id, back: backOf() };
    act(() => retargetSample(result.current, result.current.activeTab.id, 'NVDA', chartTicker));
    retargets.folded = { tabs: shapes(result.current.tabs), active: result.current.activeTab.id, back: backOf() };
    act(() => retargetSample(result.current, result.current.activeTab.id, '!!', chartTicker));
    retargets.refused = shapes(result.current.tabs);
    act(() => result.current.stepHistory(result.current.activeTab.id, 'back'));
    retargets.steppedBack = { tabs: shapes(result.current.tabs), last: userLocalStorage.getItem(lastChartStorageKey(PANEL_WS)) };
    retargets.stored = userLocalStorage.getItem(threadTabsStorageKey(PANEL_WS, 'retarget'));
    unmount();
  }

  // How wide the panel stands for each kind in front or landing.
  const kinds = ['empty', 'file', 'memory', 'status', 'browser', 'preview', 'chart', 'drive', 'tool', 'sources', 'widget', null];
  const widths = Object.fromEntries(kinds.map((kind) => [String(kind), {
    kind: panelWidthKind(kind as Parameters<typeof panelWidthKind>[0]),
    fresh: panelWidthFor(kind as Parameters<typeof panelWidthFor>[0], {}, 640),
    kept: panelWidthFor(kind as Parameters<typeof panelWidthFor>[0], { status: 300, document: 700, surface: 500 }, 640),
  }]));

  // Each ask landed on a fresh strip, with what the panel was told to do.
  const targets: Record<string, unknown> = {};
  for (const [name, target] of Object.entries(targetSamples())) {
    for (const drive of [true, false, null]) {
      if (drive !== true && name !== 'drive') continue;
      const calls: string[] = [];
      const log = (what: string) => (...args: unknown[]) => { calls.push(`${what} ${JSON.stringify(args)}`); };
      const previews = { open: log('previews.open') } as unknown as Parameters<typeof usePanelTarget>[0]['previews'];
      const { result, unmount } = renderHook(() => {
        const tabs = useFileTabs(PANEL_WS, null, { persist: false });
        usePanelTarget({
          target: target as unknown as Parameters<typeof usePanelTarget>[0]['target'],
          tabs, previews,
          openFileRef: log('openFileRef') as unknown as Parameters<typeof usePanelTarget>[0]['openFileRef'],
          cancelPending: log('cancelPending'), clearSearch: log('clearSearch'), setTreeOpen: log('setTreeOpen'),
          setScopeDir: log('setScopeDir'), onTargetHandled: log('handled'), onCommentFocus: log('commentFocus'), drive,
        });
        return tabs;
      });
      targets[drive === true ? name : `${name} drive=${drive}`] = { tabs: shapes(result.current.tabs), active: result.current.activeTab.id, calls };
      unmount();
    }
  }

  // The panel drawn on a strip holding one tab of each stored kind, parked on the empty tab.
  const drawn: Record<string, unknown> = {};
  const launcherOf = (l: { key: string; label: string; icon: unknown }) => ({ key: l.key, label: l.label, icon: iconName(l.icon) });
  const stripJson = legacy.mixed.replace('"active":4', '"active":-1').replace('"tabs":[', '"tabs":[{"kind":"settings"},{"kind":"memory"},{"kind":"memo"},{"kind":"browser"},');
  let sends: Record<string, unknown>;
  panelProbe.on = true;
  probe.features = ALL_FEATURES;
  try {
    for (const readOnly of [false, true]) {
      for (const browser of [false, true]) {
        panelProbe.browser = browser;
        panelProbe.strip = null;
        panelProbe.tree = null;
        const threadId = `drawn-${readOnly}-${browser}`;
        userLocalStorage.setItem(threadTabsStorageKey(PANEL_WS, threadId), stripJson);
        userLocalStorage.setItem(lastChartStorageKey(PANEL_WS), 'TSLA');
        const browserView = browser ? ({} as never) : null;
        const { container } = render(withShell(createElement(FilePanel, {
          workspaceId: PANEL_WS, threadId, onClose: () => {}, files: ['notes.md'], readOnly, browserView,
        } as never), '/chat/t/t1'));
        await flush();
        const strip = panelProbe.strip as { tabs: Tab[]; newTabMenu: { kinds: { key: string; label: string; icon: unknown; open: () => void }[]; apps: { key: string; label: string; icon: unknown }[] } } | null;
        const tree = panelProbe.tree as { pinned: { key: string; label: string; icon: unknown }[] } | null;
        const entry: Record<string, unknown> = {
          tabs: strip ? shapes(strip.tabs) : null,
          tabList: stableIds(container.querySelector('[role="tablist"]')?.outerHTML ?? '<none>'),
          pinned: tree ? tree.pinned.map(launcherOf) : null,
          newTabMenu: strip ? { kinds: strip.newTabMenu.kinds.map(launcherOf), apps: strip.newTabMenu.apps.map(launcherOf) } : null,
        };
        const chartLauncher = strip?.newTabMenu.kinds.find((l) => l.key === 'chart');
        if (chartLauncher) {
          act(() => chartLauncher.open());
          await flush();
          const after = panelProbe.strip as { tabs: Tab[]; activeId: string } | null;
          entry.chartLauncherOpens = after ? { tabs: shapes(after.tabs), active: after.activeId } : null;
        }
        drawn[`readOnly=${readOnly} browser=${browser}`] = entry;
        cleanup();
      }
    }
    sends = await sendSamples();
  } finally {
    panelProbe.on = false;
    panelProbe.browser = false;
  }

  return { stored, legacyRead, matches, retargets, widths, targets, drawn, sends };
}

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
          intros: introsOf(fresh.deployedIntrosFor()),
          tasksWithThisMac: fresh.deployedTasksFor().map((task) => task.id),
          tasksWithoutThisMac: fresh.deployedTasksFor().filter((task) => task.offeredOn !== 'thisMac').map((task) => task.id),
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
  const { INLINE_ARTIFACT_MAP, INLINE_ARTIFACT_TOOLS, isInlineArtifactReady, cardTargetOf, openCardTarget } = cardsModule;
  const symbolOf = (target: { ask: object } | null) => (target ? (target.ask as { symbol: string }).symbol : null);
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
    openCardTarget(artifact, (target) => went.push(`${target.packKind}:${symbolOf(target)}`), () => went.push('result'));
    openCardTarget(artifact, null, () => went.push('result'));
    return [name, { symbol: symbolOf(cardTargetOf(artifact)), opens: went }];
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
  // The brokerage registry: whether the server's packs offer it, and the mark a listed vendor draws.
  const { brokerageArt } = await import('@/lib/brandArt');
  const { offeredBrokerageRegistry } = await import('@/lib/brokerageRegistry');
  const { offeredPacks } = await import('@/packs/offered');
  const served = offeredPacks((featuresProbe.answer as { packs?: string[] } | undefined)?.packs);
  const brokerageRegistry = {
    offered: offeredBrokerageRegistry(served) !== undefined,
    mark: brokerageArt({ name: 'moomoo' })?.src ?? null,
  };
  return { switches, badges, aside, brokerageRegistry };
}

// --- Message blocks: what the transcript builds from published chart layers, and the comment anchors. ---

type Block = import('@/pages/ChatAgent/components/messageList/buildRenderBlocks').RenderBlock;
type Projection = import('@/pages/ChatAgent/components/messageList/contentProjection').ContentProjection;
type Record_ = import('@/pages/ChatAgent/components/messageList/types').MessageRecord;
type LayerCard = { id: string; key: string | null; workspaceId: string | null; symbol: string; timeframe: string; layers: { layer_id: string; title: string }[] };

/** Where this commit keeps a block's kind and a layer card's content. */
function blockKindOf(block: Block): string {
  return block.type === 'pack' ? block.kind : block.type;
}
function layerCardOf(block: Block): LayerCard | null {
  return block.type === 'pack' && block.kind === 'chart_layers' ? (block.card as unknown as LayerCard) : null;
}
/** Where this commit plans the report rows' cards. */
async function reportCardsOf(projected: { message: Record_; turnIndex: number | null }[]) {
  const { planReportBlocks } = await import('@/pages/ChatAgent/components/messageList/blockKinds');
  const plan = planReportBlocks(projected as never);
  return {
    byReport: Object.fromEntries([...plan.byReport].map(([id, blocks]) => [id, blocks.map((b) => cardShape(b.card as unknown as LayerCard))])),
    omit: projected.map(({ message }) => [...(plan.leftByMessage.get(message)?.get('chart_layers') ?? [])]),
    omitOf: (message: Record_) => plan.leftByMessage.get(message),
  };
}
async function chartSurfaceContext() {
  return (await import('@/packs/finance/chat/ChartSurfaceContext')).ChartSurfaceContext;
}

function cardShape(card: LayerCard) {
  return {
    id: card.id, key: card.key, workspaceId: card.workspaceId, symbol: card.symbol, timeframe: card.timeframe,
    layers: card.layers.map((l) => `${l.layer_id}@${l.title}`),
  };
}

function blockShape(block: Block): Record<string, unknown> {
  const kind = blockKindOf(block);
  const card = layerCardOf(block);
  if (card) return { kind, key: block.key, card: cardShape(card) };
  switch (block.type) {
    case 'activity':
      return { kind, key: block.key, items: block.items.map((i) => `${i.id}:${i._liveState}`) };
    case 'text':
      return { kind, key: block.key, text: block.segment.content ?? '' };
    case 'compact_artifact':
      return { kind, key: block.key, toolCallId: block.toolCallId, card: block.card };
    default:
      return { kind, key: block.key };
  }
}

function projectionShape(projection: Projection) {
  return {
    blocks: projection.blocks.map(blockShape),
    roles: Object.fromEntries(projection.roles),
    nextExpiry: projection.nextExpiry,
    hasRetained: projection.hasRetained,
    hasProcess: projection.hasProcess,
  };
}

const LAYER_WS = PANEL_WS;
const layerEntry = (symbol: string, timeframe: string, layerId: string, title: string, over: Record<string, unknown> = {}) => ({
  chart_id: `${symbol}:${timeframe}`, symbol, timeframe, workspace_id: LAYER_WS,
  layer_id: layerId, title, summary: `Why ${title}, in words long enough to wrap.`, as_of: '2026-07-10', ...over,
});
const doneCall = (id: string, toolName: string, artifact?: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
  toolName, toolCall: { id, name: toolName, args: {} }, isInProgress: false, isComplete: true, isFailed: false,
  toolCallResult: { content: 'SUCCESS', ...(artifact ? { artifact } : {}) }, _createdAt: CHAT_NOW - 60_000, ...extra,
});
const LAYERS_A = [layerEntry('NVDA', '1day', 'channel', 'Rising channel')];
const LAYERS_B = [
  layerEntry('NVDA', '1day', 'levels', 'Support levels'),
  layerEntry('AAPL', '1hour', 'gap', 'Opening gap'),
  layerEntry('NVDA', '1day', 'channel', 'Rising channel, revised'),
];

/** Hand-built messages, as the stream and the replay leave them. */
function blockSamples(): Record<string, Record_> {
  const message = (id: string, segments: unknown[], tools: Record<string, unknown>, over: Record<string, unknown> = {}) => ({
    id, role: 'assistant', content: '', contentType: 'text', isStreaming: false, turnIndex: 0,
    contentSegments: segments, reasoningProcesses: {}, toolCallProcesses: tools, ...over,
  }) as unknown as Record_;
  const layered = [
    { type: 'text', content: 'Looking at NVDA.', order: 0 },
    { type: 'tool_call', toolCallId: 'c1', order: 1 },
    { type: 'text', content: 'Now the levels and the gap.', order: 2 },
    { type: 'tool_call', toolCallId: 'c2', order: 3 },
    { type: 'text', content: 'Done: the channel holds.', order: 4 },
  ];
  return {
    plainText: message('m-plain', [{ type: 'text', content: 'Just words.', order: 0 }], {}),
    textWithTools: message('m-tools', [
      { type: 'text', content: 'Checking.', order: 0 },
      { type: 'tool_call', toolCallId: 'r1', order: 1 },
      { type: 'tool_call', toolCallId: 'q1', order: 2 },
      { type: 'text', content: 'Here it is.', order: 3 },
    ], {
      r1: doneCall('r1', 'Read'),
      q1: doneCall('q1', 'get_quote', CHAT_SAMPLES.quote),
    }),
    layers: message('m-layers', layered, {
      c1: doneCall('c1', 'ExecuteCode', { type: 'execute_code', chart_layers: LAYERS_A }),
      c2: doneCall('c2', 'Bash', { type: 'bash', chart_layers: LAYERS_B }),
    }),
    layersNoWorkspace: message('m-nows', layered.slice(0, 2), {
      c1: doneCall('c1', 'ExecuteCode', { chart_layers: [layerEntry('TSLA', '1week', 'x', 'Loose', { workspace_id: null })] }),
    }),
    layersMidStream: message('m-mid', layered.slice(0, 4), {
      c1: doneCall('c1', 'ExecuteCode', { type: 'execute_code', chart_layers: LAYERS_A }, { _createdAt: CHAT_NOW - 1_000 }),
      c2: { toolName: 'Bash', toolCall: { id: 'c2', name: 'Bash', args: {} }, isInProgress: true, isComplete: false, _createdAt: CHAT_NOW - 500 },
    }, { isStreaming: true }),
  };
}

type StreamProcessorArgs = Parameters<typeof import('@/pages/ChatAgent/session/stream/processStreamEvent').createStreamEventProcessor>;

/** The same turn as `layers`, built by this build's stream processor from its events. */
async function streamedLayers() {
  const { createStreamEventProcessor } = await import('@/pages/ChatAgent/session/stream/processStreamEvent');
  const queryClient = new QueryClient();
  const touched: string[] = [];
  const cache = queryClient.getQueryCache();
  const unsubscribe = cache.subscribe((e) => {
    if (e.type === 'updated' || e.type === 'added') touched.push(`${e.type}:${e.type === 'updated' ? e.action.type : ''}:${JSON.stringify(e.query.queryKey)}`);
  });
  let messages = [
    { id: 'u0', role: 'user', content: 'chart it', turnIndex: 0 },
    { id: 'a1', role: 'assistant', content: '', isStreaming: true, turnIndex: 0, contentSegments: [], reasoningProcesses: {}, toolCallProcesses: {} },
  ] as unknown as Record_[];
  const setMessages = (updater: (prev: Record_[]) => Record_[]) => {
    messages = updater(messages);
  };
  const rt = {
    queryClient, setMessages, queueMessages: setMessages, flushMessages: () => {}, updateSubagentCard: () => {},
    currentMessageRef: { current: 'a1' }, lastEventIdRef: { current: null }, currentRunIdRef: { current: null },
    latestRunIdRef: { current: null }, latestRunEpochRef: { current: 0 }, threadIdRef: { current: 'thread-1' },
    pendingAnalystBackfillRef: { current: new Map() },
  };
  const deps = {
    clearModelStatus: () => {}, refreshMarketWatch: () => {}, refreshWakeups: () => {}, refreshCommands: () => {},
    armReportBack: () => {}, refreshWorkspaces: () => {}, refreshWorkspaceFolder: null,
  };
  const refs = {
    contentOrderCounterRef: { current: 0 }, currentReasoningIdRef: { current: null }, currentToolCallIdRef: { current: null },
    subagentStateRefs: {}, steeringAtOrderRef: { current: null }, isReconnect: false,
  };
  const process = createStreamEventProcessor(
    rt as unknown as StreamProcessorArgs[0], deps as unknown as StreamProcessorArgs[1], 'a1',
    refs as unknown as StreamProcessorArgs[3], () => null,
  );
  const send = (event: Record<string, unknown>) => process(event as never);
  const nvda = { ...LAYERS_A[0], layer: { version: 1, kind: 'overlay', elements: [] } };
  // A chart already open has read the server's list.
  queryClient.setQueryData(['chartLayers', LAYER_WS, 'NVDA'], []);
  const snapshots: Record<string, unknown> = {};
  const assistant = () => messages.find((m) => m.id === 'a1')!;
  send({ event: 'message_chunk', content_type: 'text', content: 'Looking at NVDA.', agent: 'main' });
  send({ event: 'tool_calls', tool_calls: [{ id: 'c1', name: 'ExecuteCode', args: {} }], agent: 'main' });
  send({ event: 'artifact', agent: 'main', artifact_type: 'chart_layer', artifact_id: 'nvda-channel', payload: { op: 'add', ...nvda } });
  await flush();
  send({ event: 'tool_call_result', tool_call_id: 'c1', content: 'SUCCESS', artifact: { type: 'execute_code', chart_layers: LAYERS_A }, agent: 'main' });
  send({ event: 'message_chunk', content_type: 'text', content: 'Now the levels and the gap.', agent: 'main' });
  send({ event: 'tool_calls', tool_calls: [{ id: 'c2', name: 'Bash', args: {} }], agent: 'main' });
  snapshots.midStream = { ...assistant() };
  send({ event: 'tool_call_result', tool_call_id: 'c2', content: 'SUCCESS', artifact: { type: 'bash', chart_layers: LAYERS_B }, agent: 'main' });
  send({ event: 'message_chunk', content_type: 'text', content: 'Done: the channel holds.', agent: 'main' });
  snapshots.settled = { ...assistant(), isStreaming: false };
  // A background command's report opens the next turn, naming the layers it published.
  send({
    event: 'metadata', run_id: 'run-2', turn_index: 1,
    report_source: { kind: 'command_report', command_id: 'bg-1', tool: 'Bash', description: 'Backtest', status: 'completed', tool_call_id: 'c2', chart_layers: [layerEntry('NVDA', '1day', 'bt', 'Backtest band')] },
  });
  await flush();
  unsubscribe();
  const report = messages.find((m) => m.id === 'report-run-2');
  return {
    snapshots,
    cache: { touched, nvda: (queryClient.getQueryData(['chartLayers', LAYER_WS, 'NVDA']) as { layer_id: string }[] | undefined)?.map((r) => r.layer_id) ?? null },
    reportRow: report ? { ...report, timestamp: '<now>' } : null,
  };
}

/** The same turn, and a report row that opens the next, as this build's history replay builds them. */
async function replayedLayers() {
  const { loadConversationHistory } = await import('@/pages/ChatAgent/session/history/replayHistory');
  const { buildRuntime, makeDeps, replayOf } = await import('@/pages/ChatAgent/session/history/__tests__/replayHarness');
  const at = { thread_id: 'thread-1' };
  const events = [
    { event: 'user_message', data: { ...at, turn_index: 0, content: 'chart it' } },
    { event: 'message_chunk', data: { ...at, turn_index: 0, role: 'assistant', content_type: 'text', content: 'Looking at NVDA.' } },
    { event: 'tool_calls', data: { ...at, turn_index: 0, tool_calls: [{ id: 'c1', name: 'ExecuteCode', args: {} }] } },
    { event: 'artifact', data: { ...at, turn_index: 0, artifact_type: 'chart_layer', artifact_id: 'nvda-channel', payload: { op: 'add', ...LAYERS_A[0] } } },
    { event: 'tool_call_result', data: { ...at, turn_index: 0, tool_call_id: 'c1', content: 'SUCCESS', status: 'success', artifact: { type: 'execute_code', chart_layers: LAYERS_A } } },
    { event: 'message_chunk', data: { ...at, turn_index: 0, role: 'assistant', content_type: 'text', content: 'Now the levels and the gap.' } },
    { event: 'tool_calls', data: { ...at, turn_index: 0, tool_calls: [{ id: 'c2', name: 'Bash', args: {} }] } },
    { event: 'tool_call_result', data: { ...at, turn_index: 0, tool_call_id: 'c2', content: 'SUCCESS', status: 'success', artifact: { type: 'bash', chart_layers: LAYERS_B } } },
    { event: 'message_chunk', data: { ...at, turn_index: 0, role: 'assistant', content_type: 'text', content: 'Done: the channel holds.' } },
    {
      event: 'user_message',
      data: {
        ...at, turn_index: 1, content: '', query_type: 'system', report_run_id: 'run-2',
        metadata: { report_source: { kind: 'command_report', command_id: 'bg-1', tool: 'Bash', description: 'Backtest', status: 'completed', tool_call_id: 'c2', chart_layers: [layerEntry('NVDA', '1day', 'bt', 'Backtest band'), layerEntry('MSFT', '1day', 'm', 'MSFT trend')] } },
      },
    },
    { event: 'message_chunk', data: { ...at, turn_index: 1, role: 'assistant', content_type: 'text', content: 'Redrawn.' } },
    { event: 'tool_calls', data: { ...at, turn_index: 1, tool_calls: [{ id: 'c3', name: 'ExecuteCode', args: {} }] } },
    { event: 'tool_call_result', data: { ...at, turn_index: 1, tool_call_id: 'c3', content: 'SUCCESS', status: 'success', artifact: { chart_layers: [layerEntry('NVDA', '1day', 'bt', 'Backtest band, final'), layerEntry('AMD', '1day', 'a', 'AMD trend')] } } },
  ];
  const { rt, read } = buildRuntime();
  const api = await import('@/pages/ChatAgent/utils/api');
  replayProbe.replay = replayOf(events);
  try {
    await loadConversationHistory(rt, makeDeps());
  } finally {
    replayProbe.replay = null;
  }
  void api;
  return read() as unknown as Record_[];
}

const replayProbe = vi.hoisted(() => ({ replay: null as null | ((threadId: string, onEvent: (e: Record<string, unknown>) => void) => Promise<void>) }));
vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => {
  const orig = await importOriginal<typeof import('@/pages/ChatAgent/utils/api')>();
  return {
    ...orig,
    replayThreadHistory: (...args: Parameters<typeof orig.replayThreadHistory>) =>
      (replayProbe.replay ? replayProbe.replay(args[0], args[1] as never) : orig.replayThreadHistory(...args)),
  };
});

/** A record as the dump keeps it: its fields minus what the clock or a counter stamps. */
function recordShape(record: Record_): Record<string, unknown> {
  const { timestamp: _t, id, ...rest } = record as Record<string, unknown>;
  void _t;
  return { id: typeof id === 'string' ? id.replace(/\d{10,}/g, '<n>') : id, ...rest };
}

async function blockTables() {
  const { projectMessageContent, blockVisible, visibleProjection } = await import('@/pages/ChatAgent/components/messageList/contentProjection');
  const { projectTurns } = await import('@/pages/ChatAgent/components/messageList/turnProjection');
  const projectOf = (message: Record_, omit?: unknown) => {
    const projection = projectMessageContent(message, { root: null }, omit as never);
    return {
      ...projectionShape(projection),
      collapsed: projection.blocks.filter((b) => blockVisible(projection, b, 'collapsed', true)).map((b) => b.key),
    };
  };
  vi.useFakeTimers({ toFake: ['Date'], now: CHAT_NOW });
  try {
    const samples = Object.fromEntries(Object.entries(blockSamples()).map(([name, message]) => [name, projectOf(message)]));
    const streamed = await streamedLayers();
    const stream = {
      midStream: projectOf(streamed.snapshots.midStream as Record_),
      settled: projectOf(streamed.snapshots.settled as Record_),
      cache: streamed.cache,
      reportRow: streamed.reportRow,
    };
    const replayed = await replayedLayers();
    const projected = projectTurns(replayed as never) as unknown as { message: Record_; turnIndex: number | null }[];
    const reports = await reportCardsOf(projected);
    const history = {
      records: replayed.map((m) => recordShape(m)),
      reports: { byReport: reports.byReport, omit: reports.omit },
      visible: visibleProjection(projected as never, { root: null }, reports.omitOf as never).map((p) => (p as unknown as { message: Record_ }).message.id),
      messages: projected.filter(({ message }) => message.role === 'assistant').map(({ message }) => projectOf(message, reports.omitOf(message))),
    };
    const drawn = await drawnLayers(replayed);
    return { samples, stream, history, drawn, send: await layerSend() };
  } finally {
    vi.useRealTimers();
  }
}

/** The transcript drawn whole, and what each layer card's button opens, through this build's right panel. */
async function drawnLayers(replayed: Record_[]) {
  const { renderHook } = await import('@testing-library/react');
  const { default: MessageList } = await import('@/pages/ChatAgent/components/MessageList');
  const { MessageActionsProvider } = await import('@/pages/ChatAgent/components/messageList/MessageActionsContext');
  const { WorkspaceProvider } = await import('@/pages/ChatAgent/contexts/WorkspaceContext');
  const { TranscriptDisplayContext } = await import('@/lib/transcriptDisplay');
  const { useRightPanel } = await import('@/pages/ChatAgent/components/chatView/useRightPanel');
  const { getShowLayersRequest, resetLayerViewForTesting } = await import('@/pages/MarketView/stores/layerViewStore');
  const Surface = await chartSurfaceContext();
  const messages = [...replayed, blockSamples().layers, blockSamples().layersNoWorkspace];
  const out: Record<string, unknown> = {};
  const hosts = {
    owner: { workspaceId: LAYER_WS, isMobile: false },
    ownerPhone: { workspaceId: LAYER_WS, isMobile: true },
    share: { workspaceId: null, isMobile: false },
  } as const;
  for (const [host, { workspaceId, isMobile }] of Object.entries(hosts)) {
    const panel = renderHook(() => useRightPanel({
      isMobile, workspaceId: workspaceId ?? 'shared', threadId: 't1', isActive: true,
      containerRef: { current: null }, setFilePanelWorkspaceId: () => {}, messages: [],
    }), { wrapper: ({ children }: { children: ReactNode }) => withShell(children, '/chat/t/t1') });
    const went: unknown[] = [];
    const actions = {
      onOpenPackTab: (target: never) => {
        panel.result.current.handleOpenPackTab(target);
      },
    };
    const list = createElement(MessageList, { messages: messages as never });
    const inWorkspace = workspaceId ? createElement(WorkspaceProvider, { workspaceId, downloadFile: null } as never, list) : list;
    const tree = createElement(TranscriptDisplayContext.Provider, { value: { turnDisplay: 'lean', streamingMode: 'paragraph' } as never },
      createElement(MessageActionsProvider, { actions: actions as never } as never, inWorkspace));
    const { container } = render(withShell(tree, '/chat/t/t1'));
    await flush();
    if (host === 'owner') out.html = stableIds(container.innerHTML);
    const regions = [...container.querySelectorAll('section[aria-label]')];
    for (const region of regions) {
      resetLayerViewForTesting();
      landed = '';
      const button = region.querySelector('header button') as HTMLElement | null;
      if (!button) continue;
      act(() => {
        fireEvent.click(button);
      });
      await flush();
      const request = getShowLayersRequest();
      went.push({
        card: region.getAttribute('aria-label'),
        button: button.getAttribute('aria-label'),
        target: panel.result.current.panelTarget,
        landed: landed || null,
        show: request ? { key: request.key, layerIds: request.layerIds } : null,
      });
    }
    out[host] = went;
    cleanup();
    panel.unmount();
  }
  // Beside a live chart the card is a chip.
  const chips: Record<string, string> = {};
  for (const [name, surface] of Object.entries({
    sameChart: { chartPresent: true, activeSymbol: 'NVDA', activeTimeframe: '1day', onJumpToChart: () => {} },
    otherChart: { chartPresent: true, activeSymbol: 'AAPL', activeTimeframe: '1day', onJumpToChart: () => {} },
  })) {
    const list = createElement(MessageList, { messages: [blockSamples().layers] as never });
    const tree = createElement(Surface.Provider, { value: surface },
      createElement(TranscriptDisplayContext.Provider, { value: { turnDisplay: 'lean', streamingMode: 'paragraph' } as never },
        createElement(MessageActionsProvider, { actions: {} } as never, createElement(WorkspaceProvider, { workspaceId: LAYER_WS, downloadFile: null } as never, list))));
    const { container } = render(withShell(tree, '/market'));
    await flush();
    chips[name] = stableIds([...container.querySelectorAll('button[title]')].filter((b) => b.closest('[data-message-id]')).map((b) => b.outerHTML).join('\n'));
    cleanup();
  }
  out.chips = chips;
  return out;
}

/** One anchor of each kind a comment can be pinned by, as the API sends it. */
const ANCHOR_SAMPLES: Record<string, Record<string, unknown>> = {
  element: { kind: 'element', path: '#main > p', label: 'Intro paragraph', quote: 'Revenue grew' },
  text: { kind: 'text', quote: 'grew 12%', prefix: 'Revenue ', suffix: ' in Q3', lines: '4' },
  named: { kind: 'named', label: 'Summary table' },
  area: { kind: 'area', count: 3, label: 'Header', elements: [{ path: '#a', quote: 'A' }, { path: '#b', quote: 'B' }, { path: '#c', label: 'C' }] },
  block: { kind: 'block', lines: '14-15', label: 'Results', quote: 'The model holds.' },
  cells: { kind: 'cells', sheet: 'Model', ranges: [{ range: 'D3:D6', values: '1, 2, 3, 4' }, { range: 'F3:F6' }] },
  region: { kind: 'region', boxes: [{ x: 0.1, y: 0.2, w: 0.3, h: 0.1, page: 2, quote: 'Figure 3' }] },
  chartOne: { kind: 'chart', marks: [{ type: 'element', layer: 'channel', layer_title: 'Rising channel', element_kind: 'drawing', element_type: 'segment', element_id: 'upper', element_name: 'Upper rail', index: 0, time: '2026-07-01', price: 182.5 }] },
  chartRegion: { kind: 'chart', marks: [{ type: 'region', start: '2025-03-03', end: '2025-04-01', low: 100, high: 120.123456789 }] },
  chartMany: { kind: 'chart', marks: [{ type: 'point', time: '2026-07-02T10:30', price: 181 }, { type: 'region', start: '2026-07-01', end: '2026-07-01', low: 1, high: 2 }] },
};

/** What a comment on each kind of target is called and where opening it goes, on a desk and a phone. */
const TARGET_SAMPLES: Record<string, { kind: string; path: string; title: string | null; entry_id?: string }> = {
  file: { kind: 'file', path: 'reports/q3.md', title: 'Q3 review' },
  fileUntitled: { kind: 'file', path: 'reports/q3.md', title: null },
  chart: { kind: 'chart', path: 'NVDA:1day', title: null },
  chartUnknownTimeframe: { kind: 'chart', path: 'NVDA:9years', title: null },
  chartBad: { kind: 'chart', path: 'not a chart', title: 'x' },
  drive: { kind: 'drive', path: 'Reports/q3.pdf', title: 'q3.pdf', entry_id: 'e1' },
};

async function commentAnchorTables() {
  const kinds = await import('@/pages/ChatAgent/components/artifactComments/anchorKinds');
  const { commentFileTitle } = await import('@/pages/ChatAgent/components/artifactComments/artifactCommentSend');
  const { commentRef } = await import('@/pages/ChatAgent/components/artifactComments/artifactCommentReply');
  const { useRightPanel } = await import('@/pages/ChatAgent/components/chatView/useRightPanel');
  const { renderHook } = await import('@testing-library/react');
  const t = i18n.t.bind(i18n) as unknown as import('i18next').TFunction;
  const anchors = Object.fromEntries(Object.entries(ANCHOR_SAMPLES).map(([name, raw]) => {
    const anchor = raw as unknown as import('@/types/api').ArtifactCommentAnchor;
    const parts = kinds.partEntries(anchor);
    return [name, {
      label: kinds.anchorLabel(anchor) ?? null,
      parts: parts ? parts.map((p) => kinds.partKey(anchor, p)) : null,
      listsEvery: kinds.listsEvery(anchor),
      outline: kinds.outlineOf(anchor),
      partLabels: kinds.partLabels(t, anchor),
      heading: kinds.draftHeading(t, anchor),
      phrase: kinds.spotPhrase(t, anchor),
    }];
  }));
  const targets: Record<string, unknown> = {};
  for (const [name, target] of Object.entries(TARGET_SAMPLES)) {
    const ref = commentRef({ artifact_id: 'art-1', workspace_id: OTHER_WS, comment_id: 'c7', ...target } as never);
    const opens: Record<string, unknown> = {};
    for (const isMobile of [false, true]) {
      const panel = renderHook(() => useRightPanel({
        isMobile, workspaceId: PANEL_WS, threadId: 't1', isActive: true,
        containerRef: { current: null }, setFilePanelWorkspaceId: () => {}, messages: [],
      }), { wrapper: ({ children }: { children: ReactNode }) => withShell(children, '/chat/t/t1') });
      landed = '';
      act(() => panel.result.current.handleOpenArtifactComment(ref));
      await flush();
      opens[isMobile ? 'phone' : 'desk'] = { target: panel.result.current.panelTarget, landed: landed || null };
      panel.unmount();
      cleanup();
    }
    targets[name] = { title: commentFileTitle(target as never), ref, opens };
  }
  return { anchors, targets, elsewhere: await elsewhereSamples() };
}

/** A chart's comments on its ticker's other timeframes, as the comment list reads them. */
async function elsewhereSamples() {
  const { renderHook } = await import('@testing-library/react');
  const { useOtherTimeframes } = await import('@/pages/ChatAgent/components/artifactComments/useOtherTimeframes');
  const { queryKeys } = await import('@/lib/queryKeys');
  const record = (path: string, unread: number) => ({ artifact_id: `art-${path}`, kind: 'chart', path, unread, workspace_id: PANEL_WS });
  const comment = (id: string, number: number) => ({ comment_id: id, number, status: 'open', unread: 0, messages: [{ author: 'user', body: `Note ${id}` }] });
  const out: Record<string, unknown> = {};
  for (const [name, target] of Object.entries({
    chart: { kind: 'chart', path: 'NVDA:1day' },
    file: { kind: 'file', path: 'NVDA:1day' },
    badChart: { kind: 'chart', path: 'nope' },
  })) {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    const records = [record('NVDA:1day', 0), record('NVDA:1week', 2), record('NVDA:5min', 0), record('NVDA:1hour', 1), record('NVDA:7years', 0)];
    client.setQueryData(queryKeys.artifacts.chartsOf(PANEL_WS, 'NVDA'), records);
    for (const r of records) client.setQueryData(queryKeys.artifacts.comments(r.artifact_id), [comment(`${r.path}-a`, 2), comment(`${r.path}-b`, 1)]);
    const hook = renderHook(() => useOtherTimeframes(PANEL_WS, target as never, { enabled: true, listed: true }), {
      wrapper: ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children),
    });
    await flush();
    const { here, unreadIds, comments, failed } = hook.result.current;
    out[name] = { here, unreadIds, failed, comments: comments.map((c) => `${c.path} ${c.timeframe} ${c.comment.comment_id}`) };
    hook.unmount();
  }
  return out;
}

/** A send from beside a chart: its view, and a layer the reader asked about, through this build's send path. */
async function layerSend(): Promise<string[]> {
  const { useRegisterChartView } = await import('@/components/chart/chartComposer');
  const { PackChatProviders } = await import('@/pages/ChatAgent/components/chatView/packProviders');
  const { createSendContext } = await import('@/pages/ChatAgent/components/chatView/sendContext');
  const { hostSendParts } = await import('@/pages/ChatAgent/components/chatView/hostSendParts');
  const { sendChatMessageStream } = await import('@/pages/ChatAgent/utils/api/messages');
  const { layerAskContext } = await import('@/pages/MarketView/utils/layerAsk');
  const view = { symbol: 'NVDA', timeframe: '1day', theme: 'dark', locale: 'en-US', from: '2026-01-02', to: '2026-07-10', width: 800, height: 400 };
  function Chart() {
    useRegisterChartView(() => view as never);
    return null;
  }
  const sendContext = createSendContext();
  render(createElement(PackChatProviders, { composer: { current: null }, sendContext }, createElement(Chart)));
  await flush();
  const parts = hostSendParts(false, [], sendContext.collect());
  cleanup();
  const ask = layerAskContext({
    symbol: 'NVDA', timeframe: '1day', layerId: 'channel', layerTitle: 'Rising channel', summary: 'Higher lows since March.',
    element: { kind: 'drawing', label: 'Upper rail', note: 'Touches thrice', anchors: [{ time: '2026-07-01', price: 182.5 }] } as never,
  });
  panelProbe.on = true;
  panelProbe.posted = [];
  try {
    await sendChatMessageStream('What about this?', 'ws', 't1', {
      additionalContext: [...parts.contexts, { type: 'chip', ...ask }] as never, ...parts.options, requestKey: 'k-layer',
    });
    return panelProbe.posted.map(({ url, body }) => `${url} ${JSON.stringify(body)}`);
  } finally {
    panelProbe.on = false;
  }
}

// --- The thread's status: the Status panel's sections, the tray's chips, the wakeup rows, and what a result refreshes. ---

const STATUS_NOW = Date.parse('2030-01-01T15:00:00Z');
const STATUS_THREAD = '7d1c2a4e-0b3f-4c55-9a61-2f8e5d9b0c17';

function statusWakeup(over: Record<string, unknown>): import('@/types/wakeups').Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2030-01-01T17:01:00Z', fired_at: null,
    price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: 190, fired_price: null, last: 198, level: 205 },
    order: null, cancellable: true, legacy: false, created_at: '2029-12-31T00:00:00Z',
    ...over,
  } as import('@/types/wakeups').Wakeup;
}

const STATUS_NEXT = '2030-01-02T14:30:00Z';
const STATUS_WAKEUPS = [
  statusWakeup({ wakeup_id: 'price' }),
  statusWakeup({
    wakeup_id: 'move', short_id: 'w_77aa',
    price: { symbol: 'TSLA', kind: 'pct_up', value: 3, pct_from: 'now', armed_price: 380, fired_price: null, last: 385, level: 391.4 },
  }),
  statusWakeup({
    wakeup_id: 'cron', short_id: 'w_91c0', label: 'Morning check', kind: 'cron', cron: '30 9 * * 1-5',
    timezone: 'America/New_York', price: null, expires_at: null, next_fire_at: STATUS_NEXT, fires_done: 2, fires_total: 5,
  }),
  statusWakeup({ wakeup_id: 'at', short_id: 'w_5d1e', kind: 'at', at: STATUS_NEXT, timezone: 'UTC', price: null, expires_at: null, next_fire_at: STATUS_NEXT }),
  statusWakeup({ wakeup_id: 'order', short_id: 'w_0be7', kind: 'order', price: null, order: { vendor_order_id: '7712045', summary: 'buy 100 NVDA, limit $200.00' } }),
  statusWakeup({ wakeup_id: 'gizmo', short_id: 'w_9999', kind: 'gizmo', price: null, expires_at: null, next_fire_at: STATUS_NEXT }),
  statusWakeup({ wakeup_id: 'gizmo-labelled', short_id: 'w_9998', label: 'Its own words', kind: 'gizmo', price: null, expires_at: null }),
  statusWakeup({
    wakeup_id: 'fired', state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z',
    price: { symbol: 'TSLA', kind: 'pct_down', value: 3, pct_from: 'previous_close', armed_price: null, fired_price: 388.4 },
  }),
  statusWakeup({ wakeup_id: 'expired', state: 'expired', cancellable: false, kind: 'order', price: null, order: { vendor_order_id: '1', summary: 'sell 5 AAPL', outcome: 'expired' } }),
  statusWakeup({
    wakeup_id: 'legacy', short_id: null, legacy: true,
    price: { symbol: 'MSFT', kind: 'pct_down', value: 4, pct_from: 'previous_close', armed_price: null, fired_price: null },
  }),
];

const STATUS_QUOTES = {
  NVDA: { price: 201.5, pct: 1.234, ext: null, places: 2, currency: 'USD', line: [199, 200, 201.5], live: true },
  'BRK.A': { price: 702345.5, pct: -0.4, ext: { price: 702400, pct: 0.01 }, places: 2, currency: 'USD', line: [1, 2], live: false },
  '^GSPC': { price: 5123.45, pct: 0, ext: null, places: 2, currency: null, line: [], live: true },
  'DOGE-USD': { price: 0.123456, pct: -2.5, ext: null, places: 6, currency: 'USD', line: [0.12, 0.123], live: true },
  TSLA: { price: 386, pct: 0.8, ext: null, places: 2, currency: 'USD', line: [385, 386], live: true },
};

const STATUS_COMMAND = {
  command_id: 'c1', tool: 'Bash', description: 'Build the report', exit_code: null, tool_call_id: 'tc-c1',
  log_path: '/tmp/c1.log', started_at: '2030-01-01T14:50:00Z', handed_off_at: '2030-01-01T14:55:00Z',
  status: 'running', failure_reason: null, ended_at: null,
};

/** Every place the thread's status is drawn, for each shape of status worth telling apart. */
async function statusTables() {
  const { default: StatusPanel } = await import('@/pages/ChatAgent/components/StatusPanel');
  const { ThreadStatusContext, threadWork } = await import('@/pages/ChatAgent/components/chatView/threadStatus');
  const { FixedThreadQuotes } = await import('@/packs/finance/chat/threadQuotes');
  const { CHIP_ORDER, trayEntries, trayContentsOf } = await import('@/pages/ChatAgent/components/chatView/useTrayContents');
  const { chipFace, useFaceContext } = await import('@/pages/ChatAgent/components/chatView/trayFaces');
  const { TrayChip } = await import('@/pages/ChatAgent/components/chatView/trayChips');
  const { TRAY_DENSITIES, MOVE_ORDER } = await import('@/pages/ChatAgent/components/chatView/trayDensity');
  type Contents = NonNullable<ReturnType<typeof trayContentsOf>>;
  type Status = import('@/pages/ChatAgent/components/chatView/threadStatus').ThreadStatus;

  const pending = STATUS_WAKEUPS.filter((w) => ['armed', 'held'].includes(w.state));
  const plan = [
    { title: 'Pull the filings', status: 'completed' },
    { title: 'Compare margins', status: 'in_progress' },
    { title: 'Write it up', status: 'pending' },
  ] as never;
  const watch = (symbols: string[], extra: Record<string, unknown> = {}) => ({ symbols, ...extra });
  const statusOf = (contents: Partial<Contents>, extra: { all?: typeof STATUS_WAKEUPS | null; awaiting?: boolean; latest?: boolean } = {}): Status => {
    const full = { watch: null, wakeups: null, commands: null, tasks: null, analysts: null, reportBack: null, plan: null, ...contents } as Contents;
    return {
      contents: trayContentsOf(full, full.plan),
      work: threadWork(full, !!extra.awaiting),
      latestPlan: extra.latest ? { steps: plan, state: 'live' } : null,
      allWakeups: extra.all === undefined ? null : extra.all && { items: extra.all, userTimezone: 'America/New_York' },
      focus: null,
      from: null,
      threadId: STATUS_THREAD,
      linked: [],
      onOpenTask: () => {},
      onOpenCommand: () => {},
      onJumpToLatest: () => {},
      onOpenStatus: () => {},
    } as Status;
  };

  const WAKEUP_LIST = { items: pending, userTimezone: 'America/New_York' };
  const SAMPLES: Record<string, Status> = {
    nothing: statusOf({}),
    nothingWakeupsRead: statusOf({}, { all: [] }),
    everything: statusOf(
      { watch: watch(['NVDA', 'BRK.A'], { content: 'As of 10:00\nNVDA 201.50', timestamp: 1893510000 }) as never, wakeups: WAKEUP_LIST, commands: [STATUS_COMMAND] as never, plan },
      { all: STATUS_WAKEUPS, awaiting: true, latest: true },
    ),
    watchUnquoted: statusOf({ watch: watch(['NEWCO', 'ZZZ'], { content: 'As of 10:00\nNEWCO 1.00\nZZZ 2.00', timestamp: 1893510000 }) as never }),
    watchWaiting: statusOf({ watch: watch(['NEWCO']) as never }),
    watchPartlyQuoted: statusOf({ watch: watch(['NVDA', 'NEWCO'], { content: 'As of 10:00\nNEWCO 1.00' }) as never }),
    wakeupsOnly: statusOf({ wakeups: WAKEUP_LIST }, { all: STATUS_WAKEUPS }),
    workAndEmptyWakeups: statusOf({ commands: [STATUS_COMMAND] as never }, { all: [] }),
  };

  const sections: Record<string, unknown> = {};
  const tray: Record<string, unknown> = {};
  vi.useFakeTimers({ toFake: ['Date'], now: STATUS_NOW });
  try {
    for (const [name, status] of Object.entries(SAMPLES)) {
      const { container } = render(withShell(
        createElement(FixedThreadQuotes, { quotes: { bySymbol: STATUS_QUOTES, phase: 'open' } } as never,
          createElement(ThreadStatusContext, { value: status }, createElement(StatusPanel))),
        '/chat/t/t1',
      ));
      await flush();
      sections[name] = {
        order: [...container.querySelectorAll('[data-status-section]')].map((el) => el.getAttribute('data-status-section')),
        html: stableIds(container.innerHTML),
      };
      cleanup();
    }

    const traySamples: Record<string, Partial<Contents>> = {
      everything: { plan, watch: watch(['NVDA', 'BRK.A'], { timestamp: 1893510000 }) as never, wakeups: WAKEUP_LIST, commands: [STATUS_COMMAND] as never, reportBack: 'A report is owed' },
      watchOne: { watch: watch(['NVDA']) as never },
      watchIndexAndCrypto: { watch: watch(['^GSPC', 'DOGE-USD']) as never },
      watchThree: { watch: watch(['BRK.A', '^GSPC', 'DOGE-USD']) as never },
      watchEight: { watch: watch(['NVDA', 'AMD', 'AAPL', 'MSFT', 'TSLA', 'META', 'GOOGL', 'AMZN']) as never },
      watchNoQuote: { watch: watch(['NVDA', 'NEWCO']) as never },
      wakeupsTimed: { wakeups: { items: pending.filter((w) => w.kind === 'at' || w.kind === 'cron'), userTimezone: 'UTC' } },
      wakeupsGizmo: { wakeups: { items: pending.filter((w) => (w.kind as string) === 'gizmo'), userTimezone: null } },
    };
    for (const [name, contents] of Object.entries(traySamples)) {
      const status = statusOf(contents);
      const entries = trayEntries(status.contents!);
      function Faces() {
        const ctx = useFaceContext();
        return createElement('div', null, entries.flatMap((entry) => TRAY_DENSITIES.map((density) => {
          const face = chipFace(entry.id, entry.value as never, density, ctx);
          return createElement('div', {
            key: `${entry.id}:${density}`,
            'data-face': `${entry.id}:${density}`,
            'data-shape': JSON.stringify({ kind: face.kind, className: face.className, title: face.title ?? null, name: face.name ?? null }),
          }, createElement('span', { 'data-content': '' }, face.content), createElement(TrayChip, { entry, density, status, ctx }));
        })));
      }
      const { container } = render(withShell(
        createElement(FixedThreadQuotes, { quotes: { bySymbol: STATUS_QUOTES, phase: 'open' } } as never,
          createElement(ThreadStatusContext, { value: status }, createElement(Faces))),
        '/chat/t/t1',
      ));
      await flush();
      tray[name] = { entries: entries.map((e) => e.id), html: stableIds(container.innerHTML) };
      cleanup();
    }
  } finally {
    vi.useRealTimers();
  }

  return {
    sections,
    chipOrder: [...CHIP_ORDER],
    moveOrder: [...MOVE_ORDER],
    tray,
    wakeupRows: await wakeupRowTables(),
    wakeupKinds: await wakeupKindTables(),
    refreshOnResult: await refreshOnResultTable(),
    toolClicks: await toolClickTable(),
    selections: await selectionTables(),
  };
}

function notice(over: Record<string, unknown>): import('@/types/wakeups').WakeNotice {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'at', notice: 'fire', seq: 1, total: 1, last: true, skipped: 0,
    fired_at: '2030-01-01T14:05:00Z', timezone: null, cron: null, price: null, order: null, ...over,
  } as import('@/types/wakeups').WakeNotice;
}

const NOTICES: Record<string, import('@/types/wakeups').WakeNotice> = {
  at: notice({ kind: 'at' }),
  atLabelled: notice({ kind: 'at', label: 'Check the open' }),
  cron: notice({ kind: 'cron', cron: '30 9 * * 1-5', timezone: 'America/New_York', seq: 2, total: 5, last: false }),
  cronElsewhere: notice({ kind: 'cron', cron: '0 * * * *', timezone: 'Asia/Tokyo' }),
  price: notice({ kind: 'price', price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: null, fired_price: 205.12 } }),
  priceBelow: notice({ kind: 'price', price: { symbol: 'NVDA', kind: 'below', value: 190.5, pct_from: null, armed_price: null, fired_price: null } }),
  priceMoveNow: notice({ kind: 'price', price: { symbol: 'TSLA', kind: 'pct_up', value: 3, pct_from: 'now', armed_price: 380, fired_price: 391.4 } }),
  priceMoveClose: notice({ kind: 'price', price: { symbol: '^GSPC', kind: 'pct_down', value: 2, pct_from: 'previous_close', armed_price: null, fired_price: null }, fired_at: '' }),
  priceLapse: notice({ kind: 'price', notice: 'lapse', price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: null, fired_price: null, expires_at: '2030-01-01T16:00:00Z' } }),
  priceLapseSoon: notice({ kind: 'price', notice: 'lapse', price: { symbol: 'NVDA', kind: 'below', value: 100, pct_from: null, armed_price: null, fired_price: null } }),
  priceNoCondition: notice({ kind: 'price', label: 'Old target' }),
  order: notice({ kind: 'order', order: { vendor_order_id: '1', summary: 'buy 10 NVDA', outcome: 'filled', avg_fill_price: 201.25, currency: 'USD' } }),
  orderOpen: notice({ kind: 'order', order: { vendor_order_id: '2', summary: 'sell 5 AAPL' } }),
  orderBare: notice({ kind: 'order', label: 'An order', seq: 2, total: 3 }),
  orderBareNoLabel: notice({ kind: 'order', short_id: 'w_0be7' }),
  gizmo: notice({ kind: 'gizmo', short_id: 'w_9999' }),
  gizmoLabelled: notice({ kind: 'gizmo', label: 'Its own words', seq: 2, total: 4 }),
};

/** The transcript's wakeup row for each kind alone, together and as a legacy alert, and the quiet fold's words. */
async function wakeupRowTables() {
  const { WakeupRow } = await import('@/pages/ChatAgent/components/messageList/WakeupRow');
  const { quietEntryText, quietHeaderText } = await import('@/pages/ChatAgent/components/messageList/wakeupRowLabels');
  const t = i18n.t.bind(i18n) as unknown as import('i18next').TFunction;
  const arrivals: Record<string, import('@/types/chat').WakeupArrival> = {};
  for (const [name, n] of Object.entries(NOTICES)) {
    arrivals[`${name} delivered`] = { source: 'delivered', notices: [n] };
    arrivals[`${name} wake`] = { source: 'wake', notices: [n], turnIndex: 1 };
  }
  arrivals['none wake'] = { source: 'wake', notices: [], turnIndex: 1 };
  arrivals['none delivered'] = { source: 'delivered', notices: [] };
  arrivals['legacy delivered'] = { source: 'delivered', notices: [], legacy: true };
  arrivals['legacy wake'] = { source: 'wake', notices: [NOTICES.price], turnIndex: 1, legacy: true };
  arrivals['two prices one symbol'] = { source: 'wake', notices: [NOTICES.price, NOTICES.priceBelow], turnIndex: 1 };
  arrivals['two prices two symbols'] = { source: 'wake', notices: [NOTICES.price, NOTICES.priceMoveNow], turnIndex: 1 };
  arrivals['index price'] = { source: 'wake', notices: [NOTICES.priceMoveClose], turnIndex: 1 };
  arrivals['price and at'] = { source: 'wake', notices: [NOTICES.price, NOTICES.at], turnIndex: 1 };
  arrivals['price and no condition'] = { source: 'wake', notices: [NOTICES.price, NOTICES.priceNoCondition], turnIndex: 1 };
  arrivals['orders'] = { source: 'wake', notices: [NOTICES.order, NOTICES.orderOpen], turnIndex: 1 };
  arrivals['order and gizmo'] = { source: 'wake', notices: [NOTICES.order, NOTICES.gizmo], turnIndex: 1 };
  arrivals['gizmos'] = { source: 'delivered', notices: [NOTICES.gizmo, NOTICES.gizmoLabelled] };

  const rows: Record<string, string> = {};
  vi.useFakeTimers({ toFake: ['Date'], now: STATUS_NOW });
  try {
    for (const [name, arrival] of Object.entries(arrivals)) {
      try {
        const { container } = render(withShell(createElement(WakeupRow, { wakeup: arrival }), '/chat/t/t1'));
        rows[name] = container.innerHTML;
      } catch (error) {
        rows[name] = `<threw ${(error as Error).message}>`;
      }
      cleanup();
    }
  } finally {
    vi.useRealTimers();
  }
  const checks = Object.entries(NOTICES).map(([name, n], i) => ({ name, check: { turnIndex: i, startedAt: STATUS_NOW - i * 3_600_000, notices: [n], end: { kind: 'quiet' as const, status: `ok ${name}` } } }));
  const quiet = Object.fromEntries(checks.map(({ name, check }) => [name, quietEntryText(check, t, 'en-US', STATUS_NOW, 'America/New_York')]));
  quiet['<header>'] = quietHeaderText(checks.map(({ check }) => check), t, 'en-US', STATUS_NOW);
  quiet['<all in one>'] = quietEntryText({ turnIndex: 0, notices: Object.values(NOTICES), end: { kind: 'quiet', status: 'all' } }, t, 'zh-CN', STATUS_NOW, 'UTC');
  return { rows, quiet };
}

// --- Wakeup kinds: every way one listed wakeup or one raw notice of each kind reads. ---

const KIND_PAST = '2030-01-01T14:00:00Z';
const KIND_WAKEUPS: Record<string, import('@/types/wakeups').Wakeup> = {
  at: statusWakeup({ kind: 'at', at: STATUS_NEXT, timezone: 'UTC', price: null, expires_at: null, next_fire_at: STATUS_NEXT }),
  cron: statusWakeup({
    kind: 'cron', cron: '30 9 * * 1-5', timezone: 'America/New_York', price: null, expires_at: null,
    next_fire_at: STATUS_NEXT, fires_done: 2, fires_total: 5,
  }),
  priceAbove: statusWakeup({}),
  priceBelow: statusWakeup({ price: { symbol: 'AAPL', kind: 'below', value: 190.5, pct_from: null, armed_price: 200, fired_price: null, last: 195, level: 190.5 } }),
  pricePctUpNow: statusWakeup({ price: { symbol: 'TSLA', kind: 'pct_up', value: 3, pct_from: 'now', armed_price: 380, fired_price: null, last: 385, level: 391.4 } }),
  pricePctDownClose: statusWakeup({ price: { symbol: '^GSPC', kind: 'pct_down', value: 2, pct_from: 'previous_close', armed_price: null, fired_price: null, last: 5100, level: 5000 } }),
  pricePctUpNowUnknown: statusWakeup({ label: 'Breakout', price: { symbol: 'TSLA', kind: 'pct_up', value: 3, pct_from: 'now', armed_price: null, fired_price: null } }),
  priceAtLevel: statusWakeup({ price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: 190, fired_price: null, last: 206, level: 205 } }),
  priceFired: statusWakeup({
    state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z',
    price: { symbol: 'TSLA', kind: 'pct_down', value: 3, pct_from: 'previous_close', armed_price: null, fired_price: 388.4 },
  }),
  priceLapsedByTime: statusWakeup({ expires_at: KIND_PAST }),
  priceLegacy: statusWakeup({ short_id: null, legacy: true, price: { symbol: 'MSFT', kind: 'pct_down', value: 4, pct_from: 'previous_close', armed_price: null, fired_price: null } }),
  orderArmed: statusWakeup({ kind: 'order', price: null, order: { vendor_order_id: '7712045', summary: 'buy 100 NVDA, limit $200.00' } }),
  orderFilled: statusWakeup({
    kind: 'order', state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z', price: null,
    order: { vendor_order_id: '1', summary: 'buy 10 NVDA', outcome: 'filled', filled_qty: 10, qty: 10, avg_fill_price: 201.25, currency: 'USD' },
  }),
  orderPartial: statusWakeup({
    kind: 'order', state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z', price: null,
    order: { vendor_order_id: '2', summary: 'sell 100 AAPL', outcome: 'partial_cancelled', filled_qty: 40, qty: 100, currency: 'EUR' },
  }),
  orderRejected: statusWakeup({
    kind: 'order', state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z', price: null,
    order: { vendor_order_id: '3', summary: 'buy 1 BRK.A', outcome: 'rejected', reason: 'no buying power' },
  }),
  orderLapsedByTime: statusWakeup({ kind: 'order', price: null, expires_at: KIND_PAST, order: { vendor_order_id: '4', summary: 'buy 5 AMD' } }),
  zzProbe: statusWakeup({ kind: 'zz_probe', price: null, expires_at: KIND_PAST, next_fire_at: STATUS_NEXT }),
  zzProbeLabelled: statusWakeup({ kind: 'zz_probe', label: 'Its own words', state: 'fired', cancellable: false, fired_at: '2030-01-01T14:05:00Z', price: null }),
};

/** The label functions the dump reads, wherever each lives. */
async function wakeupLabelFns() {
  const labels = await import('@/pages/ChatAgent/components/wakeupLabels');
  const words = await import('@/packs/finance/wakeups/words');
  type W = import('@/types/wakeups').Wakeup;
  type Distance = import('@/packs/finance/wakeups/words').PriceDistance;
  // The tray's pick before it read each kind's note: the armed price nearest its level.
  const nearestPriceWakeup = (items: readonly W[], liveOf: (symbol: string) => number | null) => {
    let nearest: { symbol: string; distance: Distance } | null = null;
    for (const w of items) {
      const price = words.armedPrice(w);
      if (!price) continue;
      const distance = words.priceDistance(price, liveOf(price.symbol));
      if (distance && distance.away > 0 && (!nearest || distance.away < nearest.distance.away)) nearest = { symbol: price.symbol, distance };
    }
    return nearest;
  };
  return { ...labels, ...words, nearestPriceWakeup };
}

/** What each sample wakeup reads as: its words, its list row, its chip, its re-read pace, and each raw notice's reading. */
async function wakeupKindTables() {
  const fns = await wakeupLabelFns();
  const { WakeupListRows } = await import('@/pages/ChatAgent/components/wakeups/WakeupList');
  const { FixedThreadQuotes } = await import('@/packs/finance/chat/threadQuotes');
  const { chipFace, useFaceContext } = await import('@/pages/ChatAgent/components/chatView/trayFaces');
  const { TRAY_DENSITIES } = await import('@/pages/ChatAgent/components/chatView/trayDensity');
  const zone = 'America/New_York';
  const words: Record<string, unknown> = {};
  for (const locale of ['en-US', 'zh-CN']) {
    const t = i18n.getFixedT(locale) as unknown as import('i18next').TFunction;
    for (const [name, w] of Object.entries(KIND_WAKEUPS)) {
      const armed = fns.armedPrice(w);
      const distances = armed && [null, 200].map((live) => {
        const distance = fns.priceDistance(armed, live);
        const isMove = armed.kind === 'pct_up' || armed.kind === 'pct_down';
        return distance && {
          distance, label: fns.distanceLabel(distance, isMove, t, locale), away: fns.awayLabel(distance, t, locale),
          percent: fns.awayPercent(distance, locale),
        };
      });
      const at = fns.wakeupsAt([w], STATUS_NOW)[0];
      words[`${locale} ${name}`] = {
        triggerText: fns.triggerText(w, t, locale, STATUS_NOW, zone),
        triggerLabel: fns.triggerLabel(w, t, locale, STATUS_NOW, zone),
        title: fns.wakeupTitle(w, t, locale, STATUS_NOW, zone),
        state: fns.stateLabel(w, t, locale, STATUS_NOW, zone),
        pending: fns.isPending(w),
        chip: fns.chipLabel([w], t, locale, STATUS_NOW, zone),
        chipShort: fns.chipShortLabel([w], t, locale, STATUS_NOW, zone),
        atNow: { same: at === w, state: at.state, cancellable: at.cancellable, next: at.next_fire_at },
        nextLapse: fns.nextWakeupLapse([w], STATUS_NOW - 7_200_000),
        armedPrice: armed,
        condition: w.price ? fns.priceConditionLabel(w.price, t, locale) : null,
        distances,
        orderOutcome: w.order ? fns.orderOutcomeLabel(w.order, t, locale) : null,
      };
    }
    words[`${locale} conditions`] = (['above', 'below', 'pct_up', 'pct_down'] as const).map((kind) => fns.conditionLabel(kind, 3.5, locale));
    const live = (symbol: string) => (symbol === 'NVDA' ? 201.5 : null);
    words[`${locale} nearest`] = {
      live: fns.nearestPriceWakeup(Object.values(KIND_WAKEUPS), live),
      monitor: fns.nearestPriceWakeup(Object.values(KIND_WAKEUPS), () => null),
    };
  }

  const rows: Record<string, unknown> = {};
  const chips: Record<string, unknown> = {};
  vi.useFakeTimers({ toFake: ['Date'], now: STATUS_NOW });
  try {
    const lists: Record<string, import('@/types/wakeups').Wakeup[]> = {
      ...Object.fromEntries(Object.entries(KIND_WAKEUPS).map(([name, w]) => [name, [w]])),
      all: Object.values(KIND_WAKEUPS),
    };
    for (const [name, items] of Object.entries(lists)) {
      for (const quoted of [true, false]) {
        const list = createElement('ul', null, createElement(WakeupListRows, { threadId: STATUS_THREAD, wakeups: items, now: STATUS_NOW, userTimezone: zone }));
        const tree = quoted ? createElement(FixedThreadQuotes, { quotes: { bySymbol: STATUS_QUOTES, phase: 'open' } } as never, list) : list;
        const { container } = render(withShell(tree, '/chat/t/t1'));
        await flush();
        rows[`${name} quoted=${quoted}`] = stableIds(container.innerHTML);
        cleanup();
      }
      function Faces() {
        const ctx = useFaceContext();
        return createElement('div', null, TRAY_DENSITIES.map((density) => {
          const face = chipFace('wakeups', { items, userTimezone: zone } as never, density, ctx);
          return createElement('div', {
            key: density,
            'data-face': density,
            'data-shape': JSON.stringify({ kind: face.kind, title: face.title ?? null, name: face.name ?? null }),
          }, face.content);
        }));
      }
      const { container } = render(withShell(
        createElement(FixedThreadQuotes, { quotes: { bySymbol: STATUS_QUOTES, phase: 'open' } } as never, createElement(Faces)),
        '/chat/t/t1',
      ));
      chips[name] = stableIds(container.innerHTML);
      cleanup();
    }
  } finally {
    vi.useRealTimers();
  }

  return { words, rows, chips, rereads: await wakeupRereadTable(), notices: await wakeNoticeTable(), artifactRefresh: await artifactRefreshTable() };
}

/** Whether the listing is read again on a short pace while each sample stands, as the hook asks the query. */
async function wakeupRereadTable() {
  const { renderHook } = await import('@testing-library/react');
  const { useThreadWakeups } = await import('@/pages/ChatAgent/hooks/useWakeups');
  const { queryKeys } = await import('@/lib/queryKeys');
  const before = probe.features;
  probe.features = [{ key: 'wakeups', enabled: true }];
  const out: Record<string, unknown> = {};
  try {
    for (const [name, w] of Object.entries(KIND_WAKEUPS)) {
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
      const key = queryKeys.threads.wakeups(STATUS_THREAD);
      client.setQueryData(key, { thread_id: STATUS_THREAD, user_timezone: null, wakeups: [w] });
      const { unmount } = renderHook(() => useThreadWakeups(STATUS_THREAD, false), {
        wrapper: ({ children }) => createElement(QueryClientProvider, { client }, children),
      });
      const query = client.getQueryCache().find({ queryKey: key })!;
      const interval = (query.observers[0].options as { refetchInterval?: unknown }).refetchInterval;
      out[name] = typeof interval === 'function' ? interval(query) : interval ?? null;
      unmount();
    }
  } finally {
    probe.features = before;
  }
  return out;
}

/** Each raw notice as the transcript reads it: alone, in a wake turn's metadata, delivered, and a price target's from before wakeups. */
async function wakeNoticeTable() {
  const { coerceWakeNotice, wakeMetaNotices, deliveredNoticeRow, wakeTurnOpener } = await import('@/pages/ChatAgent/session/wakeupEvents');
  const fired = '2030-01-01T14:05:00Z';
  const base = { short_id: 'w_1', seq: 1, total: 1, last: true, skipped: 0, fired_at: fired };
  const raws: Record<string, unknown> = {
    at: { ...base, wakeup_id: 'a', kind: 'at', timezone: 'UTC', extra: 'dropped' },
    cron: { ...base, wakeup_id: 'c', kind: 'cron', cron: '0 * * * *', timezone: 'Asia/Tokyo', seq: 2, total: 5, last: false, skipped: 1, label: 'Hourly' },
    priceAbove: { ...base, wakeup_id: 'p1', kind: 'price', price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: 190, fired_price: 205.12, last: 205.1, level: 205 } },
    priceBelow: { ...base, wakeup_id: 'p2', kind: 'price', notice: 'lapse', price: { symbol: 'AAPL', kind: 'below', value: 190.5, expires_at: '2030-01-01T16:00:00Z' } },
    pricePctUp: { ...base, wakeup_id: 'p3', kind: 'price', price: { symbol: 'TSLA', kind: 'pct_up', value: 3, pct_from: 'now', armed_price: 380 } },
    pricePctDown: { ...base, wakeup_id: 'p4', kind: 'price', price: { symbol: '^GSPC', kind: 'pct_down', value: 2, pct_from: 'bogus' } },
    priceUnreadable: { ...base, wakeup_id: 'p5', kind: 'price', price: { kind: 'above', value: 1 } },
    priceBadKind: { ...base, wakeup_id: 'p6', kind: 'price', price: { symbol: 'X', kind: 'sideways', value: 1 } },
    orderFilled: { ...base, wakeup_id: 'o1', kind: 'order', order: { vendor_order_id: '1', summary: 'buy 10 NVDA', outcome: 'filled', avg_fill_price: 201.25, currency: 'USD', qty: 10, filled_qty: 10 } },
    orderOddOutcome: { ...base, wakeup_id: 'o2', kind: 'order', order: { summary: 'sell 5 AAPL', outcome: 'vanished', reason: 7 } },
    orderBare: { ...base, wakeup_id: 'o3', kind: 'order', order: 'not a record' },
    zzProbe: { ...base, wakeup_id: 'z1', kind: 'zz_probe', label: 'Its own words', gizmo: { a: 1 } },
    zzProbeBare: { wakeup_id: 'z2', kind: 'zz_probe' },
    noKind: { ...base, wakeup_id: 'n1' },
    emptyKind: { ...base, wakeup_id: 'n2', kind: '' },
    numberKind: { ...base, wakeup_id: 'n3', kind: 7 },
    noId: { ...base, kind: 'at' },
    list: [{ wakeup_id: 'x', kind: 'at' }],
  };
  const coerced = Object.fromEntries(Object.entries(raws).map(([name, raw]) => [name, coerceWakeNotice(raw)]));
  const at = new Date('2030-01-01T14:06:00Z');
  const target = { target_id: 't1', notice: 'hit', symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, fired_price: 205.2, fired_at: fired };
  const rows = {
    meta: wakeMetaNotices({ wakeup: { notices: Object.values(raws) } }),
    metaNotList: wakeMetaNotices({ wakeup: { notices: 'x' } }),
    deliveredZz: deliveredNoticeRow({ content: '', wakeup: raws.zzProbe } as never, at),
    deliveredPrice: deliveredNoticeRow({ content: '', wakeup: raws.priceAbove } as never, at),
    deliveredBadKind: deliveredNoticeRow({ content: '', wakeup: raws.emptyKind } as never, at),
    targetHit: deliveredNoticeRow({ content: '', market_alert: target } as never, at),
    targetExpiring: deliveredNoticeRow({ content: '', market_alert: { target_id: 't2', notice: 'expiring', symbol: 'AAPL', kind: 'pct_down', value: 4, pct_from: 'previous_close', expires_at: '2030-01-01T20:00:00Z' } } as never, at),
    targetBare: deliveredNoticeRow({ content: '', market_alert: { target_id: 't3' } } as never, at),
    targetNoId: deliveredNoticeRow({ content: '', market_alert: { symbol: 'NVDA' } } as never, at),
    wakeTargets: wakeTurnOpener(3, { market_target: { notices: [target, { target_id: 't4', notice: 'expiring' }, { symbol: 'none' }] } }, at),
    wakeTarget: wakeTurnOpener(4, { market_target: target }, at),
    wakeMixed: wakeTurnOpener(5, { wakeup: { notices: [raws.at, raws.zzProbe, raws.priceAbove, raws.noKind] } }, at),
    wakeLive: wakeTurnOpener(6, {}, at, 'market_target'),
  };
  return { coerced, rows };
}

/** Which re-read a result's artifact sets off, whichever tool returned it. */
async function artifactRefreshTable() {
  const { createStreamEventProcessor } = await import('@/pages/ChatAgent/session/stream/processStreamEvent');
  type P = Parameters<typeof createStreamEventProcessor>;
  const samples: Record<string, [string, unknown]> = {
    orderWakeup: ['place_order', { order_wakeup: { wakeup_id: 'w1' } }],
    orderWakeupOtherTool: ['get_quote', { order_wakeup: { wakeup_id: 'w1' } }],
    orderWakeupNull: ['place_order', { order_wakeup: null }],
    orderWakeupOnSchedule: ['schedule_wakeup', { order_wakeup: { wakeup_id: 'w1' } }],
    otherArtifact: ['place_order', { order: { id: 1 } }],
    noArtifact: ['place_order', undefined],
  };
  const out: Record<string, string[]> = {};
  for (const [name, [tool, artifact]] of Object.entries(samples)) {
    const called: string[] = [];
    const deps = new Proxy({}, {
      get: (_target, key) => (key === 'refreshWorkspaceFolder' ? null : () => {
        if (typeof key === 'string' && key.startsWith('refresh')) called.push(key);
      }),
    });
    let messages = [{
      id: 'a1', role: 'assistant', content: '', isStreaming: true, turnIndex: 0, contentSegments: [], reasoningProcesses: {}, toolCallProcesses: {},
    }] as unknown[];
    const setMessages = (updater: (prev: unknown[]) => unknown[]) => {
      messages = updater(messages);
    };
    const rt = {
      setMessages, queueMessages: setMessages, flushMessages: () => {}, updateSubagentCard: () => {},
      currentMessageRef: { current: 'a1' }, lastEventIdRef: { current: null }, threadIdRef: { current: 'thread-1' },
      pendingAnalystBackfillRef: { current: new Map() }, subagentHistory: { toolCalls: new Map() },
    };
    const refs = {
      contentOrderCounterRef: { current: 0 }, currentReasoningIdRef: { current: null }, currentToolCallIdRef: { current: null },
      subagentStateRefs: {}, steeringAtOrderRef: { current: null }, isReconnect: false,
    };
    const run = createStreamEventProcessor(rt as unknown as P[0], deps as unknown as P[1], 'a1', refs as unknown as P[3], () => null);
    try {
      run({ event: 'tool_calls', tool_calls: [{ id: `tc-${name}`, name: tool, args: {} }], _eventId: 1 } as never);
      run({ event: 'tool_call_result', tool_call_id: `tc-${name}`, content: 'ok', artifact, _eventId: 2 } as never);
      out[name] = called;
    } catch (error) {
      out[name] = [`<threw ${(error as Error).message}>`];
    }
    void messages;
  }
  return out;
}

/** Which re-read a call's result sets off, by tool, as the stream runs it. */
async function refreshOnResultTable() {
  const { createStreamEventProcessor } = await import('@/pages/ChatAgent/session/stream/processStreamEvent');
  type P = Parameters<typeof createStreamEventProcessor>;
  const tools = ['watch_market', 'schedule_wakeup', 'ThreadStatus', 'get_quote', 'place_order', 'unknown_tool'];
  const out: Record<string, string[]> = {};
  for (const tool of tools) {
    const called: string[] = [];
    const deps = new Proxy({}, {
      get: (_target, key) => (key === 'refreshWorkspaceFolder' ? null : (...args: unknown[]) => {
        if (typeof key === 'string' && key.startsWith('refresh')) called.push(key);
        void args;
      }),
    });
    let messages = [{
      id: 'a1', role: 'assistant', content: '', isStreaming: true, turnIndex: 0, contentSegments: [], reasoningProcesses: {}, toolCallProcesses: {},
    }] as unknown[];
    const setMessages = (updater: (prev: unknown[]) => unknown[]) => {
      messages = updater(messages);
    };
    const rt = {
      setMessages, queueMessages: setMessages, flushMessages: () => {}, updateSubagentCard: () => {},
      currentMessageRef: { current: 'a1' }, lastEventIdRef: { current: null }, threadIdRef: { current: 'thread-1' },
      pendingAnalystBackfillRef: { current: new Map() }, subagentHistory: { toolCalls: new Map() },
    };
    const refs = {
      contentOrderCounterRef: { current: 0 }, currentReasoningIdRef: { current: null }, currentToolCallIdRef: { current: null },
      subagentStateRefs: {}, steeringAtOrderRef: { current: null }, isReconnect: false,
    };
    const run = createStreamEventProcessor(rt as unknown as P[0], deps as unknown as P[1], 'a1', refs as unknown as P[3], () => null);
    try {
      run({ event: 'tool_calls', tool_calls: [{ id: `tc-${tool}`, name: tool, args: {} }], _eventId: 1 } as never);
      run({ event: 'tool_call_result', tool_call_id: `tc-${tool}`, content: 'ok', _eventId: 2 } as never);
      out[tool] = called;
    } catch (error) {
      out[tool] = [`<threw ${(error as Error).message}>`];
    }
  }
  return out;
}

/** Where a click on a call's row in the chat lands, by call and whether the thread is watching. */
async function toolClickTable() {
  const { renderHook } = await import('@testing-library/react');
  const { useRightPanel } = await import('@/pages/ChatAgent/components/chatView/useRightPanel');
  const call = (id: string, name: string, args?: Record<string, unknown>) => ({
    toolName: name, toolCall: { id, name, args }, toolCallResult: { content: 'ok' }, isComplete: true,
  });
  const calls = {
    watch: call('w1', 'watch_market', { symbols: ['NVDA'], action: 'watch' }),
    unwatch: call('u1', 'watch_market', { symbols: ['NVDA'], action: 'unwatch' }),
    cancel: call('c1', 'watch_market', { action: 'cancel' }),
    noArgs: call('n1', 'watch_market'),
    other: call('o1', 'get_quote', { symbols: ['NVDA'] }),
  };
  const messages = [{ toolCallProcesses: Object.fromEntries(Object.values(calls).map((c) => [c.toolCall.id, c])) }];
  const out: Record<string, unknown> = {};
  for (const watching of [true, false]) {
    for (const [name, c] of Object.entries(calls)) {
      const { result, unmount } = renderHook(() => useRightPanel({
        isMobile: false, workspaceId: 'ws', isActive: true, containerRef: { current: null }, setFilePanelWorkspaceId: () => {},
        messages: messages as never, watching,
      }), { wrapper: ({ children }) => withShell(children, '/chat/t1') });
      act(() => result.current.handleToolCallDetailClick(c.toolCall.id));
      out[`${name} watching=${watching}`] = result.current.panelTarget;
      unmount();
    }
  }
  return out;
}

/** A user message's chart selections as its bubble draws them, and the preview one opens. */
async function selectionTables() {
  const { ProjectedBubble } = await import('@/pages/ChatAgent/components/messageList/__tests__/projected');
  const { MessageActionsProvider } = await import('@/pages/ChatAgent/components/messageList/MessageActionsContext');
  const selection = (over: Record<string, unknown>) => ({
    selectionType: 'region', symbol: 'NVDA', timeframe: '1day', priceLow: 180.5, priceHigh: 205.25, decimals: 2,
    timeStart: '2030-01-01T00:00:00Z', timeEnd: '2030-01-05T00:00:00Z',
    bars: [{ time: '2030-01-02T00:00:00Z', open: 181, high: 190, low: 180.5, close: 189, volume: 1000 }],
    ...over,
  });
  const samples: Record<string, unknown[] | undefined> = {
    region: [selection({})],
    priceLevelNote: [selection({ selectionType: 'price_level', priceLow: 199.999, priceHigh: 199.999, decimals: 3, comment: 'Support?' })],
    indexAndHk: [selection({ symbol: '^GSPC', priceLow: 5000, priceHigh: 5100, decimals: undefined }), selection({ symbol: '0700.HK', timeframe: '1hour' })],
    none: undefined,
  };
  const out: Record<string, unknown> = {};
  for (const [name, chartSelections] of Object.entries(samples)) {
    const message = {
      id: `m-${name}`, role: 'user', content: 'What about this?', contentType: 'text', timestamp: new Date('2030-01-01T00:00:00Z'),
      isStreaming: false, chartSelections,
    };
    const { container } = render(withShell(
      createElement(MessageActionsProvider, { actions: {} } as never, createElement(ProjectedBubble, { message: message as never, turnIndex: 0, isTurnTail: false })),
      '/chat/t/t1',
    ));
    const cards = [...container.querySelectorAll('button[title]')].filter((b) => b.textContent && /NVDA|GSPC|0700/.test(b.textContent));
    const drawn = stableIds(container.innerHTML);
    let preview: string | null = null;
    if (cards[0]) {
      fireEvent.click(cards[0]);
      await flush();
      preview = stableIds(document.querySelector('[role="dialog"]')?.outerHTML ?? '<no dialog>');
    }
    out[name] = { drawn, preview };
    cleanup();
  }
  return out;
}

// --- A stopped call's card, what a running app or a page offers, and what a preference reset keeps. ---

const DUMP_ORDERS: Record<string, import('@/types/sse').OrderProposal> = {
  limitBuy: {
    action: 'place', mode: 'live', vendor: 'moomoo', account_ref: '12345678', asset_class: 'equity',
    instrument: { kind: 'equity', symbol: 'US.AAPL' }, side: 'buy', qty: '1', order_type: 'limit', limit_price: '100', time_in_force: 'day',
  },
  cancel: { action: 'cancel', mode: 'live', vendor: 'moomoo', account_ref: '12345678', target_ref: '11111111-2222-4333-8444-555555555555' },
  notionalSell: {
    action: 'place', mode: 'paper', vendor: 'alpaca', instrument: { kind: 'equity', symbol: 'NVDA' }, side: 'sell',
    notional: { amount: '2500', currency: 'USD' } as never, order_type: 'market', time_in_force: 'gtc',
  },
  spread: {
    action: 'place', mode: 'live', vendor: 'robinhood', instrument: { kind: 'combo', strategy: 'iron condor' }, side: 'buy', qty: '2',
    order_type: 'limit', limit_price: '1.25',
  },
  partial: { action: 'place', mode: 'live', vendor: 'webull' },
};

/** Which card a stopped call draws, as drawn, and what its buttons hand back. */
async function approvalTables() {
  const { default: ToolApprovalCard } = await import('@/pages/ChatAgent/components/ToolApprovalCard');
  const { toolApprovalCards, isToolApprovalInterrupt } = await import('@/pages/ChatAgent/session/interrupts/toolApprovalCard');
  // Found wherever it lives, so the same probe reads it before and after a move.
  const [summaryLoader] = Object.values(import.meta.glob('/src/**/orderSummary.ts'));
  const summary = (await summaryLoader()) as {
    orderTicket(order: import('@/types/sse').OrderProposal, options: { hidden: boolean; locale: string }): unknown;
    orderReadFully(order: import('@/types/sse').OrderProposal): boolean;
    ORDER_ACTION_KEY: unknown; ORDER_TOTAL_KEY: unknown; ORDER_REF_KEY: unknown; ORDER_SUMMARY_KEYS: unknown;
  };

  const tickets: Record<string, unknown> = {};
  for (const [name, order] of Object.entries(DUMP_ORDERS)) {
    for (const locale of ['en-US', 'zh-CN']) {
      for (const hidden of [false, true]) {
        tickets[`${name} ${locale} hidden=${hidden}`] = summary.orderTicket(order, { hidden, locale });
      }
    }
    tickets[`${name} readFully`] = summary.orderReadFully(order);
  }
  const keys = { action: summary.ORDER_ACTION_KEY, total: summary.ORDER_TOTAL_KEY, ref: summary.ORDER_REF_KEY, summaryKeys: summary.ORDER_SUMMARY_KEYS };

  const requests: Record<string, import('@/types/sse').ActionRequest[]> = {
    order: [{ name: 'mcp__moomoo__trading_order_place', args: { code: 'US.AAPL', qty: '1' }, tool_call_id: 'call-1', attempt_id: 'attempt-1', order: DUMP_ORDERS.limitBuy }],
    orderUnnamed: [{ name: 'place_order', args: {}, order: DUMP_ORDERS.cancel }],
    batch: [
      { name: 'mcp__moomoo__trading_order_place', args: {}, attempt_id: 'a1', order: DUMP_ORDERS.limitBuy },
      { name: 'mcp__moomoo__trading_order_place', args: {}, attempt_id: 'a2', order: DUMP_ORDERS.notionalSell },
    ],
    plain: [{ name: 'mcp__acme__send_email', args: { to: 'a@example.com', subject: 'Hi' }, tool_call_id: 'call-2' }],
    notDirect: [{ name: 'Bash', args: { command: 'ls' } }],
  };
  const states = Object.fromEntries(Object.entries(requests).map(([name, list]) => [name, {
    routed: [undefined, 'order_approval'].map((kind) => isToolApprovalInterrupt(kind, list[0])),
    cards: JSON.stringify(toolApprovalCards(list, 'int-1', 'fallback')),
  }]));

  const plain = toolApprovalCards(requests.plain, 'int-1', 'f')[0].state;
  const ordered = (order: import('@/types/sse').OrderProposal) =>
    ({ ...toolApprovalCards([{ ...requests.order[0], order }], 'int-1', 'f')[0].state });
  const variants: Record<string, { data: object; act: boolean; resultPending?: boolean; resultLost?: boolean }> = {
    plainPending: { data: plain, act: true },
    plainUnanswered: { data: plain, act: false },
    plainApproved: { data: { ...plain, status: 'approved' }, act: true },
    plainRejected: { data: { ...plain, status: 'rejected', reason: 'not now' }, act: true },
    ...Object.fromEntries(Object.entries(DUMP_ORDERS).map(([name, order]) => [`order ${name} pending`, { data: ordered(order), act: true }])),
    orderUnanswered: { data: ordered(DUMP_ORDERS.limitBuy), act: false },
    orderSending: { data: { ...ordered(DUMP_ORDERS.limitBuy), status: 'approved' }, act: true, resultPending: true },
    orderApproved: { data: { ...ordered(DUMP_ORDERS.limitBuy), status: 'approved' }, act: true },
    orderRejected: { data: { ...ordered(DUMP_ORDERS.limitBuy), status: 'rejected', reason: 'wrong account' }, act: true },
    orderNullPayload: { data: { ...plain, order: null }, act: true },
  };

  const drawn: Record<string, unknown> = {};
  for (const [name, { data, act, resultPending, resultLost }] of Object.entries(variants)) {
    const answers: unknown[] = [];
    const props = {
      data: data as never,
      resultPending,
      resultLost,
      ...(act ? { onApprove: () => answers.push('approve'), onReject: (reason?: string) => answers.push({ reject: reason ?? null }) } : {}),
    };
    const { container } = render(withShell(createElement(ToolApprovalCard, props), '/chat/t/t1'));
    await flush();
    const html = stableIds(container.innerHTML);
    const testIds = [...container.querySelectorAll('[data-testid]')].map((el) => el.getAttribute('data-testid'));
    const field = container.querySelector('input[type="text"]') as HTMLInputElement | null;
    const buttons = [...container.querySelectorAll('button')];
    const approve = buttons.find((b) => b.textContent === i18n.t('toolArtifact:directTool.approve'));
    const reject = buttons.find((b) => b.textContent === i18n.t('toolArtifact:directTool.reject'));
    if (approve) fireEvent.click(approve);
    if (field) fireEvent.change(field, { target: { value: '  too big  ' } });
    if (reject) fireEvent.click(reject);
    if (field) fireEvent.change(field, { target: { value: '   ' } });
    if (reject) fireEvent.click(reject);
    drawn[name] = { html, testIds, answers };
    cleanup();
  }
  return { tickets, keys, states, drawn };
}

/** What a page in the panel and a running app offer, in order, as drawn. */
async function pageActionTables() {
  const { useFileComments } = await import('@/pages/ChatAgent/components/filePanel/useFileComments');
  const { PreviewCrumbs } = await import('@/pages/ChatAgent/components/filePanel/PreviewCrumbs');
  const { InlinePreviewCard } = await import('@/pages/ChatAgent/components/charts/InlinePreviewCard');
  const { WorkspaceProvider } = await import('@/pages/ChatAgent/contexts/WorkspaceContext');
  const WS = '11111111-2222-4333-8444-555555555555';
  const out: Record<string, unknown> = {};

  // The crumb row's tools beside a framed page: each element's component and its data props, nested lists flattened.
  const elements = (node: unknown): unknown[] => {
    if (Array.isArray(node)) return node.flatMap(elements);
    if (!node || typeof node !== 'object' || !('type' in node)) return node == null || node === false ? [] : [String(node)];
    const element = node as { type: unknown; props: Record<string, unknown> };
    if (typeof element.type === 'symbol') return elements(element.props.children);
    const props = Object.fromEntries(Object.entries(element.props)
      .filter(([, v]) => typeof v !== 'function' && typeof v !== 'object')
      .sort(([a], [b]) => a.localeCompare(b)));
    return [{ component: componentName(element.type), props }];
  };
  const fakeUi = new Proxy({}, { get: () => () => null }) as never;
  let held: { tools: unknown } | null = null;
  const hold = (comments: { tools: unknown }) => {
    held = comments;
  };
  function Harness({ file, onRead }: { file: string; onRead: (comments: { tools: unknown }) => void }) {
    onRead(useFileComments({
      workspaceId: WS, tabId: 'tab-1', file, commentViewer: 'html', source: false, active: true, readAt: null,
      ui: fakeUi, threadId: 'thread-1', dismissSelection: () => {},
    }));
    return null;
  }
  const inWorkspace = (child: ReactNode) => withShell(createElement(WorkspaceProvider, { workspaceId: WS, downloadFile: null } as never, child), '/chat/t/thread-1');
  let pageTools: unknown = null;
  for (const file of ['reports/q3.html', 'notes.md']) {
    render(inWorkspace(createElement(Harness, { file, onRead: hold })));
    const tools = (held as { tools: unknown } | null)?.tools ?? null;
    if (file.endsWith('.html')) pageTools = tools;
    out[`page ${file}`] = elements(tools);
    cleanup();
  }
  // Each of the page's actions beside its comment tools, drawn alone.
  const actionElements = [(pageTools as { props?: { children?: unknown } } | null)?.props?.children].flat(3).filter((el) =>
    el && typeof el === 'object' && 'type' in el && componentName((el as { type: unknown }).type) !== 'CommentTools');
  out.pageDrawn = actionElements.map((el) => {
    const { container } = render(inWorkspace(el as ReactNode));
    const html = stableIds(container.innerHTML);
    cleanup();
    return html;
  });

  // A running app's crumb row, the owner's, a read-only one, and one with no workspace.
  const entry = { port: 3000, title: 'App', path: '/timeline.html', loading: false } as never;
  for (const [name, props] of Object.entries({
    owner: { entry, onRefresh: () => {}, workspaceId: WS, threadId: 'thread-1' },
    readOnly: { entry, onRefresh: () => {}, workspaceId: WS, threadId: 'thread-1', readOnly: true },
    noWorkspace: { entry, onRefresh: () => {} },
  })) {
    const { container } = render(withShell(createElement(PreviewCrumbs, props as never), '/chat/t/thread-1'));
    out[`crumbs ${name}`] = stableIds(container.innerHTML);
    cleanup();
  }

  // An app's card in the transcript, its menu opened.
  const artifact = { type: 'preview_url', url: 'https://preview.example.com/', port: 3000, command: 'npm run dev', title: 'App', path: '/timeline.html' };
  const { container } = render(withShell(
    createElement(WorkspaceProvider, { workspaceId: WS, downloadFile: null } as never, createElement(InlinePreviewCard, { artifact, onClick: () => {} })),
    '/chat/t/thread-1',
  ));
  const card = stableIds(container.innerHTML);
  const trigger = container.querySelector('.turn-file-more') as HTMLElement | null;
  if (trigger) {
    trigger.focus();
    fireEvent.keyDown(trigger, { key: 'Enter' });
    await flush();
  }
  const menu = document.querySelector('[role="menu"]');
  out.appCard = card;
  out.appMenu = menu ? [...menu.querySelectorAll('[role="menuitem"]')].map((item) => ({
    text: item.textContent, disabled: item.getAttribute('data-disabled') !== null, html: stableIds(item.innerHTML),
  })) : '<no menu>';
  cleanup();
  return out;
}

/** The requests a preference reset sends and what it saves back, for rows that hold each kind of kept key. */
async function preferenceResetTables() {
  const { useClearPreferences } = await import('@/hooks/useUpdatePreferences');
  const rows: Record<string, { row: unknown; failures: number }> = {
    lookAndDashboards: {
      row: { other_preference: { card_style: 'flat', theme: 'dark', custom_dashboards: { list: [{ code: 'c1', kind: 'app' }], current: 'c1' }, unrelated: 1 }, agent_preference: { depth: 'deep' } },
      failures: 0,
    },
    dashboardsOnly: { row: { other_preference: { custom_dashboards: { list: [], current: null } } }, failures: 0 },
    lookOnly: { row: { other_preference: { theme: 'light' } }, failures: 0 },
    nothingKept: { row: { other_preference: { unrelated: 1 } }, failures: 0 },
    noRow: { row: null, failures: 0 },
    saveBackRetried: { row: { other_preference: { custom_dashboards: { list: [], current: null } } }, failures: 2 },
    saveBackGivenUp: { row: { other_preference: { custom_dashboards: { list: [], current: null } } }, failures: Infinity },
  };
  const out: Record<string, unknown> = {};
  resetProbe.on = true;
  try {
    for (const [name, { row, failures }] of Object.entries(rows)) {
      resetProbe.row = row;
      resetProbe.failures = failures;
      resetProbe.calls = [];
      let reset: (() => Promise<unknown>) | null = null;
      const hold = (run: () => Promise<unknown>) => {
        reset = run;
      };
      function Harness({ onRead }: { onRead: (run: () => Promise<unknown>) => void }) {
        const { mutateAsync } = useClearPreferences();
        onRead(() => mutateAsync());
        return null;
      }
      render(withShell(createElement(Harness, { onRead: hold }), '/settings'));
      let result: unknown;
      await act(async () => {
        try {
          result = await (reset as unknown as () => Promise<unknown>)();
        } catch (error) {
          result = `<threw ${(error as Error).message}>`;
        }
      });
      out[name] = { calls: resetProbe.calls, result };
      cleanup();
    }
  } finally {
    resetProbe.on = false;
  }
  return out;
}

// --- The command palette: its kinds, what a typed prefix opens, and what fixed sources draw. ---

const PALETTE_NOW = Date.parse('2030-03-04T15:00:00Z');
const PALETTE_THREADS = {
  rates: '0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d',
  earnings: '1b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e',
  supply: '2c3d4e5f-6a7b-4c8d-9e0f-1a2b3c4d5e6f',
  margin: '3d4e5f6a-7b8c-4d9e-8f0a-2b3c4d5e6f7a',
};

/** Spans of `text` each word covers at its first place. */
function wordSpans(text: string, words: readonly string[]): [number, number][] {
  return words.flatMap((word): [number, number][] => {
    const at = text.toLowerCase().indexOf(word);
    return at < 0 ? [] : [[at, at + word.length]];
  });
}

/** The server's answer to a palette search: the fixed rows whose text holds every word, of the kinds asked for. */
function paletteAnswer(params: import('@/api/search').SearchParams): import('@/api/search').SearchResponse {
  const words = params.q.toLowerCase().split(/\s+/).filter(Boolean);
  const holds = (text: string) => words.length > 0 && words.every((word) => text.toLowerCase().includes(word));
  const kinds = params.kinds === undefined ? null : new Set(typeof params.kinds === 'string' ? [params.kinds] : params.kinds);
  const asked = (kind: string) => !kinds || kinds.has(kind as never);
  const thread = (id: string, title: string, at: string, pinned = false) => ({
    thread_id: id, title, workspace_id: PANEL_WS, workspace_name: 'Semis', automation_name: null, updated_at: at,
    is_pinned: pinned, has_title: true, match: wordSpans(title, words),
  });
  const threads = [
    thread(PALETTE_THREADS.supply, 'Apple supply chain notes', '2030-03-02T10:00:00Z'),
    thread(PALETTE_THREADS.margin, 'AAPL margin call', '2030-02-20T10:00:00Z', true),
    thread(PALETTE_THREADS.rates, 'Rates outlook', '2030-03-04T12:00:00Z', true),
  ].filter((hit) => holds(hit.title));
  const snippet = 'We trimmed AAPL into the print; apple services grew while rates held.';
  const turns = holds(snippet)
    ? [{
        thread_id: PALETTE_THREADS.earnings, thread_title: 'AAPL earnings preview', workspace_id: OTHER_WS, workspace_name: 'Home',
        turn_index: 3, side: 'agent' as const, snippet, matches: wordSpans(snippet, words), turn_at: '2030-03-01T09:30:00Z',
        is_pinned: false, has_title: true,
      }]
    : [];
  const files = ['notes/apple-model.xlsx', 'rates/curve.md']
    .filter(holds)
    .map((file) => ({
      workspace_id: PANEL_WS, workspace_name: 'Semis', path: file, name: file.split('/').pop()!, size: 1200,
      modified_at: '2030-03-03T08:00:00Z', match: wordSpans(file, words),
    }));
  return {
    threads: asked('threads') ? threads : [],
    turns: asked('turns') ? turns : [],
    files: asked('files') ? files : [],
    next_cursor: { threads: null, turns: null, files: null },
    failed: [],
  };
}

function palettePreview(threadId: string, turnIndex: number | null | undefined): import('@/api/search').SearchPreview {
  return {
    thread_id: threadId, title: threadId === PALETTE_THREADS.rates ? 'Rates outlook' : 'AAPL earnings preview',
    workspace_id: PANEL_WS, workspace_name: 'Semis', turn_index: turnIndex ?? 5, turn_at: '2030-03-01T09:30:00Z',
    user_text: 'How did apple and rates do?', answer_text: 'AAPL **beat** on services; rates held.',
  };
}

/** A query client holding every list the palette reads, fresh for as long as the dump runs. */
async function paletteClient(): Promise<QueryClient> {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const { allWorkspacesKey } = await import('@/hooks/useAllWorkspaces');
  const { homeWorkspaceQuery } = await import('@/hooks/useHomeWorkspace');
  const { recentThreadsQuery } = await import('@/pages/ChatAgent/utils/threadQueries');
  const { portfolioHoldingsQuery, watchlistItemsQuery } = await import('@/packs/finance/hooks/membershipQueries');
  const { sessionLineQuery } = await import('@/lib/bars/sessionQuery');
  const home = { workspace_id: OTHER_WS, name: 'Home', status: 'running', is_home: true };
  const semis = { workspace_id: PANEL_WS, name: 'Semis', status: 'running', is_home: false };
  client.setQueryData(allWorkspacesKey('activity', true), { workspaces: [semis, home], total: 2 });
  client.setQueryData(homeWorkspaceQuery(client).queryKey, home as never);
  client.setQueryData(recentThreadsQuery(50).queryKey, {
    threads: [
      { thread_id: PALETTE_THREADS.rates, title: 'Rates outlook', workspace_id: PANEL_WS, updated_at: '2030-03-04T12:00:00Z', is_pinned: true },
      { thread_id: PALETTE_THREADS.earnings, title: 'AAPL earnings preview', workspace_id: OTHER_WS, updated_at: '2030-03-01T09:00:00Z' },
    ],
  } as never);
  client.setQueryData(portfolioHoldingsQuery.queryKey, [{ user_portfolio_id: 'p1', symbol: 'AAPLW', name: 'Apple Warrants', exchange: 'OTC' }]);
  client.setQueryData(watchlistItemsQuery.queryKey, {
    items: [{ watchlist_item_id: 'w1', symbol: 'APLE', name: 'Apple Hospitality REIT', exchange: 'NYSE' }],
    currentWatchlistId: 'wl1',
  } as never);
  client.setQueryData(sessionLineQuery('AAPL').queryKey, {
    date: '2030-03-01', values: [199, 200.5, 199.8, 201.5], at: [0, 0.3, 0.6, 1], previousClose: 199.25, opens: 570, closes: 960,
  } as never);
  return client;
}

let paletteAt: { path: string; state: unknown } | null = null;
function PaletteLocation() {
  const { pathname, search, state } = useLocation();
  useEffect(() => {
    paletteAt = { path: pathname + search, state: state ?? null };
  });
  return null;
}

/** Real time passes for the searches' debounces, then the promises they started settle. */
async function paletteSettle(waits: number) {
  for (let i = 0; i < waits; i += 1) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 300));
    });
  }
  await flush();
}

/** The palette opened with `typed` as its first keys, over the fixed sources. */
async function drawPalette(typed: string, waits: number) {
  const { default: CommandPalette } = await import('@/components/CommandPalette/CommandPalette');
  const client = await paletteClient();
  const closed: number[] = [];
  render(
    createElement(
      QueryClientProvider,
      { client },
      createElement(
        MemoryRouter,
        { initialEntries: ['/chat'] },
        createElement(CommandPalette, { open: true, onClose: () => closed.push(1), typed, returnFocus: () => null }),
        createElement(PaletteLocation),
      ),
    ),
  );
  await paletteSettle(waits);
  return closed;
}

/** What the open palette shows: its field, its groups of rows, its note and its pane, and the whole of it as HTML. */
function paletteShown() {
  const root = document.querySelector('.command-palette');
  if (!root) return null;
  const field = root.querySelector('input');
  const text = (el: Element | null) => el?.textContent ?? null;
  return {
    field: {
      value: field?.value ?? null,
      label: field?.getAttribute('aria-label') ?? null,
      placeholder: field?.getAttribute('placeholder') ?? null,
      chips: [...root.querySelectorAll('.command-palette-chip-label')].map(text),
    },
    note: text(root.querySelector('.command-palette-note')),
    groups: [...root.querySelectorAll('[role="listbox"] [role="group"]')].map((group) => ({
      label: group.getAttribute('aria-label'),
      rows: [...group.querySelectorAll('[role="option"]')].map((row) => ({
        text: row.textContent,
        selected: row.getAttribute('aria-selected'),
      })),
    })),
    actions: [...root.querySelectorAll('[role="listbox"] > [role="option"]')].map(text),
    prefixes: [...root.querySelectorAll('.command-palette-prefixes > span:not(.sr-only)')].map(text),
    pane: root.querySelector('.command-palette-pane') ? stableIds(root.querySelector('.command-palette-pane')!.innerHTML) : null,
    html: stableIds(root.outerHTML),
  };
}

/** The row whose text starts with `start`, in the open palette's results, if it lists one. */
function findPaletteRow(start: string): HTMLElement | undefined {
  return [...document.querySelectorAll<HTMLElement>('.command-palette [role="listbox"] [role="group"] [role="option"]')]
    .find((el) => el.textContent?.startsWith(start));
}

function paletteRow(start: string): HTMLElement {
  const row = findPaletteRow(start);
  if (!row) throw new Error(`no palette row starting "${start}"`);
  return row;
}

/**
 * A row's actions, as its ⋯ lists them, and what each does when picked from
 * a fresh palette: where the app went, what was copied or opened in a new
 * tab, whether the palette closed, and the view it opened in its place.
 */
async function paletteRowActions(typed: string, row: string, waits: number, run: (label: string) => boolean) {
  await drawPalette(typed, waits);
  // A row of a kind the server's packs do not offer is not listed at all.
  if (!findPaletteRow(row)) {
    cleanup();
    return null;
  }
  const more = paletteRow(row).querySelector<HTMLElement>('.command-palette-more');
  if (more) fireEvent.click(more);
  const labels = more ? paletteShown()!.actions : [paletteRow(row).textContent];
  cleanup();
  const ran: Record<string, unknown> = {};
  for (const [index, label] of labels.entries()) {
    if (!label || !run(label)) continue;
    paletteProbe.copied = [];
    const opened: string[] = [];
    const open = vi.spyOn(window, 'open').mockImplementation((url) => {
      opened.push(String(url));
      return null;
    });
    try {
      const closed = await drawPalette(typed, waits);
      paletteAt = null;
      const target = paletteRow(row);
      const button = target.querySelector<HTMLElement>('.command-palette-more');
      if (button) {
        fireEvent.click(button);
        fireEvent.click(document.querySelectorAll<HTMLElement>('.command-palette [role="listbox"] > [role="option"]')[index]);
      } else {
        fireEvent.click(target);
      }
      await paletteSettle(3);
      const after = closed.length > 0 ? null : paletteShown();
      ran[label] = {
        closed: closed.length > 0,
        went: paletteAt,
        copied: [...paletteProbe.copied],
        newTab: opened,
        view: after && { field: after.field, groups: after.groups, pane: after.pane, html: after.html },
      };
    } finally {
      open.mockRestore();
      cleanup();
    }
  }
  return { labels, ran };
}

async function paletteTables() {
  const { recordRecentTicker } = await import('@/lib/recentTickers');
  const { userLocalStorage } = await import('@/lib/userStorage');
  const { ROOT, typeText } = await import('@/components/CommandPalette/scope');
  const out: Record<string, unknown> = { language: i18n.language };

  // What typing reads as, at the top and in a workspace's scope.
  const workspace = { kind: 'workspace' as const, workspaceId: PANEL_WS, name: 'Semis' };
  const parsed: Record<string, unknown> = {};
  for (const text of ['$AAPL', '$', ' $ AAPL', '$$AAPL', '#x', '>x', '/x', '"x"', '@x', 'AAPL', 'x']) {
    for (const [where, spec] of [['top', ROOT], ['workspace', { place: workspace, lens: null }]] as const) {
      const frames = typeText([{ spec, query: '', chosenId: null, lead: null }], text);
      parsed[`${where} ${JSON.stringify(text)}`] = frames.map(({ spec: s, query }) => ({ spec: s, query }));
    }
  }
  out.parsed = parsed;

  paletteProbe.on = true;
  vi.useFakeTimers({ toFake: ['Date'], now: PALETTE_NOW });
  recordRecentTicker('MSFT', PALETTE_NOW - 3_600_000);
  try {
    // Every view: a prefix alone, a prefix with words, and words alone.
    const views: Record<string, unknown> = {};
    const serverWaits = (typed: string) => (/^[$]/.test(typed) ? 0 : 3);
    for (const typed of ['', '$', '/', '#', '"', '@', '>', '$AAPL', '$apple', '$zzz', 'AAPL', 'apple', 'rates', '#rates', '"apple', '/apple', '@semis', '>theme', '>x']) {
      await drawPalette(typed, serverWaits(typed));
      views[JSON.stringify(typed)] = paletteShown();
      cleanup();
    }
    out.views = views;

    // Each ticker row's actions run, and a thread row's that leave the thread as it is.
    const runAll = () => true;
    const keepsThread = (label: string) => !/^(Pin to top|Unpin|Archive)/.test(label);
    out.actions = {
      'AAPL in $AAPL': await paletteRowActions('$AAPL', 'AAPL', 0, runAll),
      'APLE in $AAPL': await paletteRowActions('$AAPL', 'APLE', 0, runAll),
      'AAPLW in $AAPL': await paletteRowActions('$AAPL', 'AAPLW', 0, runAll),
      'MSFT in $': await paletteRowActions('$', 'MSFT', 0, runAll),
      'AAPL in AAPL': await paletteRowActions('AAPL', 'AAPL', 3, runAll),
      'Rates outlook in #rates': await paletteRowActions('#rates', 'Rates outlook', 3, keepsThread),
    };
  } finally {
    vi.useRealTimers();
    paletteProbe.on = false;
    userLocalStorage.removeItem('palette:recent-tickers');
  }
  return out;
}

// --- The desktop menu bar page, its tray lines and the Desktop settings panel. ---

const MENUBAR_NOW = Date.parse('2030-03-05T15:30:00Z');

const MENUBAR_SNAPSHOTS: Record<string, Record<string, unknown>> = {
  NVDA: { symbol: 'NVDA', price: 201.5, change: 2.5, change_percent: 1.256, previous_close: 199, currency: 'USD', asset_class: 'stock', tier: 'realtime', source: 'fmp' },
  AAPL: { symbol: 'AAPL', price: 231.2, change: -1.8, change_percent: -0.7725, previous_close: 233, currency: 'USD', asset_class: 'stock', tier: 'realtime', source: 'fmp' },
  MSFT: { symbol: 'MSFT', price: 410, change: 0, change_percent: 0, previous_close: 410, currency: 'USD', asset_class: 'stock', tier: 'delayed_15m', source: 'fmp' },
  TSLA: { symbol: 'TSLA', price: 386.4, change: 6.4, change_percent: 1.684, previous_close: 380, currency: 'USD', asset_class: 'stock', tier: 'realtime', source: 'fmp' },
  GSPC: { symbol: 'GSPC', price: 5123.45, change: 12.5, change_percent: 0.2446, previous_close: 5110.95, asset_class: 'index', tier: 'delayed_15m', source: 'fmp' },
  IXIC: { symbol: 'IXIC', price: 16234.1, change: -40.2, change_percent: -0.247, previous_close: 16274.3, asset_class: 'index', tier: 'delayed_15m', source: 'fmp' },
  DJI: { symbol: 'DJI', price: 39001.2, change: 100, change_percent: 0.257, previous_close: 38901.2, asset_class: 'index', tier: 'delayed_15m', source: 'fmp' },
  VIX: { symbol: 'VIX', price: 14.2, change: -0.3, change_percent: -2.07, previous_close: 14.5, asset_class: 'index', tier: 'delayed_15m', source: 'fmp' },
};

const MENUBAR_WATCHLISTS: Record<string, string[]> = { w1: ['NVDA', 'AAPL', 'TSLA'], w2: ['MSFT', 'NVDA'] };

/** The server's side of every read the page and the panel make, from fixed data; null for a path it has no answer for. */
function menubarAnswer(url: URL): { status: number; body: unknown } {
  const p = url.pathname;
  const ok = (body: unknown) => ({ status: 200, body });
  if (p === '/api/v1/market-data/market-status') return ok({ market: 'open', afterHours: false, earlyHours: false });
  if (/^\/api\/v1\/market-data\/snapshots\/(stocks|indexes)$/.test(p)) {
    const symbols = (url.searchParams.get('symbols') ?? '').split(',');
    return ok({ snapshots: symbols.flatMap((s) => (MENUBAR_SNAPSHOTS[s] ? [MENUBAR_SNAPSHOTS[s]] : [])) });
  }
  if (p === '/api/v1/users/me/portfolio') {
    return ok({ holdings: [
      { user_portfolio_id: 'p1', symbol: 'AAPL', quantity: 10, currency: 'USD' },
      { user_portfolio_id: 'p2', symbol: 'MSFT', quantity: 5, currency: 'USD' },
    ] });
  }
  if (p === '/api/v1/users/me/watchlists') {
    return ok({ watchlists: [
      { watchlist_id: 'w1', name: 'Default', is_default: true },
      { watchlist_id: 'w2', name: 'Tech', is_default: false },
    ] });
  }
  const items = /^\/api\/v1\/users\/me\/watchlists\/([^/]+)\/items$/.exec(p);
  if (items) {
    const list = MENUBAR_WATCHLISTS[decodeURIComponent(items[1])];
    return list
      ? ok({ items: list.map((symbol, i) => ({ watchlist_item_id: `i${i}`, symbol })) })
      : { status: 404, body: { detail: 'Not found' } };
  }
  if (p === '/api/v1/threads') return ok({ threads: [], total: 0 });
  return { status: 404, body: { detail: 'Not found' } };
}

function menubarView(over: { menubar?: Record<string, unknown>; panel?: Record<string, unknown> } = {}): Record<string, unknown> {
  return {
    notifications: { turn: true, needs_input: true, wakeup: false, automation: true, started: false },
    menubar: {
      enabled: true,
      items: [{ kind: 'portfolio' }, { symbol: 'NVDA', kind: 'stock' }, { symbol: 'GSPC', kind: 'index' }],
      style: 'rotate', rotateSeconds: 4, show: 'change', extendedHours: true, logo: true,
      ...over.menubar,
    },
    panel: {
      sections: ['market', 'portfolio', 'watchlist', 'agent'].map((id) => ({ id, visible: true })),
      tiles: ['GSPC', 'IXIC', 'DJI', 'VIX'].map((symbol) => ({ symbol, kind: 'index' })),
      watchlistId: null,
      watchlistRows: 5,
      ...over.panel,
    },
    badge: 'count', openAtLogin: false, shortcut: 'CommandOrControl+Shift+Space', keepRunningInTray: true, automaticUpdates: true,
    support: {
      menubarPanel: true, trayTitle: true, trayLogo: true, badge: ['count', 'dot', 'off'], openAtLogin: true, shortcut: true,
      keepRunningInTray: true, notificationActions: true, automaticUpdates: true,
    },
  };
}

const MENUBAR_VIEWS: Record<string, Record<string, unknown>> = {
  default: menubarView(),
  reorderedOneHidden: menubarView({
    menubar: { items: [{ symbol: 'AAPL', kind: 'stock' }, { kind: 'portfolio' }], style: 'side', show: 'both', extendedHours: false },
    panel: {
      sections: [{ id: 'watchlist', visible: true }, { id: 'agent', visible: true }, { id: 'market', visible: false }, { id: 'portfolio', visible: true }],
      tiles: [{ symbol: 'AAPL', kind: 'stock' }, { symbol: 'GSPC', kind: 'index' }],
      watchlistId: 'w2',
      watchlistRows: 2,
    },
  }),
  unknownSection: menubarView({
    menubar: { items: [{ symbol: 'TSLA', kind: 'stock' }], show: 'price' },
    panel: {
      sections: [{ id: 'market', visible: true }, { id: 'news', visible: true }, { id: 'agent', visible: true }, { id: 'portfolio', visible: false }, { id: 'watchlist', visible: true }],
      watchlistId: 'gone',
      watchlistRows: 3,
    },
  }),
};

async function menubarSettle() {
  for (let i = 0; i < 8; i += 1) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 25));
    });
  }
}

/** The calls kept since `from`, as the bridge got them. */
function menubarCallsSince(from: number) {
  return menubarProbe.calls.slice(from);
}

async function menubarTables() {
  const { Component } = await import('react');
  type CatchProps = { children: ReactNode };
  class Catch extends Component<CatchProps, { error: Error | null }> {
    override state = { error: null as Error | null };
    static getDerivedStateFromError(error: Error) {
      return { error };
    }
    override render() {
      return this.state.error ? createElement('pre', { 'data-crashed': '' }, this.state.error.message.split('\n')[0]) : this.props.children;
    }
  }
  const { default: MenubarPage } = await import('@/pages/DesktopMenubar/MenubarPage');
  const { DesktopPanel } = await vi.importActual<typeof import('@/pages/Settings/panels/DesktopPanel')>('@/pages/Settings/panels/DesktopPanel');
  const { DEFAULT_MENUBAR, DEFAULT_PANEL } = await import('@/lib/desktopSettings');
  const { SETTINGS, settingSearchText } = await import('@/pages/Settings/sections');
  const t = (key: string) => i18n.t(key);

  const realFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://localhost');
    menubarProbe.fetched.push(`${init?.method ?? 'GET'} ${url.pathname}${url.search}`);
    const { status, body } = menubarAnswer(url);
    return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
  }) as typeof fetch;
  menubarProbe.on = true;
  vi.useFakeTimers({ toFake: ['Date'], now: MENUBAR_NOW });
  const page: Record<string, unknown> = {};
  const panel: Record<string, unknown> = {};
  try {
    for (const [name, view] of Object.entries(MENUBAR_VIEWS)) {
      menubarProbe.view = JSON.parse(JSON.stringify(view));
      menubarProbe.signedIn = true;
      menubarProbe.fetched = [];
      const start = menubarProbe.calls.length;
      const { container } = render(withShell(createElement(Catch, null, createElement(MenubarPage)), '/desktop/menubar'));
      await menubarSettle();
      const drawn = stableIds(container.innerHTML);
      const sent = menubarCallsSince(start);
      const beforeRefresh = menubarProbe.calls.length;
      await act(async () => {
        menubarProbe.trayRefresh?.();
      });
      await menubarSettle();
      const onRefresh = menubarCallsSince(beforeRefresh);
      const clicks: { button: string; sent: unknown[] }[] = [];
      for (const button of [...container.querySelectorAll('button')]) {
        if (button.hasAttribute('aria-pressed')) continue;
        const at = menubarProbe.calls.length;
        fireEvent.click(button);
        await flush();
        clicks.push({ button: button.getAttribute('aria-label') ?? button.textContent ?? '', sent: menubarCallsSince(at) });
      }
      const escAt = menubarProbe.calls.length;
      fireEvent.keyDown(window, { key: 'Escape' });
      const escape = menubarCallsSince(escAt);
      page[name] = {
        sections: [...container.querySelectorAll('.mb-panel > section')].map((el) => el.getAttribute('aria-label')),
        html: drawn,
        sent,
        onRefresh,
        clicks,
        escape,
        fetched: [...new Set(menubarProbe.fetched)].sort(),
      };
      cleanup();
    }

    menubarProbe.view = menubarView();
    menubarProbe.signedIn = false;
    const outAt = menubarProbe.calls.length;
    const out = render(withShell(createElement(Catch, null, createElement(MenubarPage)), '/desktop/menubar'));
    await menubarSettle();
    const outSent = menubarCallsSince(outAt);
    const outHtml = stableIds(out.container.innerHTML);
    const outClickAt = menubarProbe.calls.length;
    for (const button of [...out.container.querySelectorAll('button')]) fireEvent.click(button);
    page.signedOut = { html: outHtml, sent: outSent, clicks: menubarCallsSince(outClickAt) };
    cleanup();
    menubarProbe.signedIn = true;

    const panelSamples: Record<string, { view: Record<string, unknown>; at: string }> = {
      ...Object.fromEntries(Object.entries(MENUBAR_VIEWS).map(([name, view]) => [name, { view, at: '/settings?tab=desktop' }])),
      iconOffSoughtTiles: { view: menubarView({ menubar: { enabled: false } }), at: '/settings?tab=desktop#panel-tiles' },
      iconOffSoughtSections: { view: menubarView({ menubar: { enabled: false } }), at: '/settings?tab=desktop#panel-sections' },
      noTrayTitle: { view: { ...menubarView(), support: { ...(menubarView().support as object), trayTitle: false, trayLogo: false, badge: undefined, shortcut: false } }, at: '/settings?tab=desktop' },
    };
    for (const [name, { view, at }] of Object.entries(panelSamples)) {
      menubarProbe.view = JSON.parse(JSON.stringify(view));
      const start = menubarProbe.calls.length;
      const { container } = render(withShell(createElement(Catch, null, createElement(DesktopPanel)), at));
      await menubarSettle();
      const html = stableIds(container.innerHTML);
      const sent = menubarCallsSince(start);
      // Each section's box flipped, then the sections list as the shell got it back.
      const toggles: unknown[] = [];
      for (const box of [...container.querySelectorAll('[data-testid^="desktop-section-"] [role="checkbox"], [data-testid^="desktop-section-"] input[type="checkbox"]')]) {
        const togAt = menubarProbe.calls.length;
        fireEvent.click(box);
        await menubarSettle();
        toggles.push(menubarCallsSince(togAt));
      }
      panel[name] = { html, sent, toggles };
      cleanup();
    }
  } finally {
    vi.useRealTimers();
    menubarProbe.on = false;
    globalThis.fetch = realFetch;
  }

  const desktopSettings = Object.entries(SETTINGS)
    .filter(([, entry]) => entry.section === 'desktop')
    .map(([id, entry]) => ({ id, entry, text: settingSearchText(entry, t) }));

  return {
    page,
    panel,
    searchable: desktopSettings,
    defaults: { menubar: DEFAULT_MENUBAR, panel: DEFAULT_PANEL },
  };
}

// --- The automations page: its trigger types, as listed, inspected, edited and sent. ---

const AUTO_NOW = Date.parse('2026-07-15T14:00:00Z');
const AUTO_HOME = 'aaaaaaaa-0000-4000-8000-000000000001';

const autoRun = (id: string, automationId: string, over: Record<string, unknown> = {}) => ({
  automation_execution_id: id,
  automation_id: automationId,
  status: 'completed',
  conversation_thread_id: `thread-${id}`,
  scheduled_at: '2026-07-15T13:00:00Z',
  started_at: '2026-07-15T13:00:05Z',
  completed_at: '2026-07-15T13:02:05Z',
  error_message: null,
  skip_reason: null,
  wait_reason: null,
  failure_reason: null,
  delivery_result: null,
  created_at: '2026-07-15T13:00:00Z',
  excerpt: 'Futures are flat ahead of a quiet data day.',
  dismissed_at: null,
  ...over,
});

const autoRow = (id: string, over: Record<string, unknown>) => ({
  automation_id: id,
  user_id: 'u1',
  name: id,
  description: null,
  trigger_type: 'cron',
  cron_expression: null,
  timezone: 'America/New_York',
  trigger_config: null,
  next_run_at: null,
  last_run_at: null,
  instruction: 'Summarize what changed and why.',
  workspace_id: PANEL_WS,
  llm_model: null,
  thread_strategy: 'continue',
  conversation_thread_id: null,
  status: 'active',
  max_failures: 3,
  failure_count: 0,
  disable_reason: null,
  delivery_config: { methods: [] },
  metadata: null,
  created_at: '2026-07-01T12:00:00Z',
  updated_at: '2026-07-01T12:00:00Z',
  last_execution: null,
  ...over,
});

/** One of each base trigger type, three price automations across its
 *  conditions and states, and one of a type nothing in the build claims. */
const AUTO_ROWS = [
  autoRow('auto-cron', {
    name: 'Morning brief', cron_expression: '0 9 * * 1-5', next_run_at: '2026-07-16T13:00:00Z',
    last_run_at: '2026-07-15T13:02:05Z', last_execution: autoRun('run-cron', 'auto-cron'),
  }),
  autoRow('auto-once', {
    name: 'Earnings preview', trigger_type: 'once', timezone: 'Europe/London', next_run_at: '2026-07-20T20:15:00Z',
    instruction: 'Preview {symbol} earnings.',
  }),
  autoRow('auto-price-above', {
    name: 'AAPL over 250', trigger_type: 'price', workspace_id: AUTO_HOME, status: 'executing',
    trigger_config: { symbol: 'AAPL', conditions: [{ type: 'price_above', value: 250 }], retrigger: { mode: 'one_shot' } },
    last_execution: autoRun('run-aapl', 'auto-price-above', { status: 'running', completed_at: null }),
  }),
  autoRow('auto-price-index', {
    name: 'S&P slides from the open', trigger_type: 'price', status: 'paused',
    trigger_config: {
      symbol: 'SPX', market: 'index', conditions: [{ type: 'pct_change_below', value: 1.5, reference: 'day_open' }],
      retrigger: { mode: 'recurring', cooldown_seconds: 14400 },
    },
  }),
  autoRow('auto-price-unquoted', {
    name: 'QQQQ under 20', trigger_type: 'price',
    trigger_config: {
      symbol: 'QQQQ', conditions: [{ type: 'price_below', value: 20 }, { type: 'pct_change_above', value: 9 }],
      retrigger: { mode: 'recurring', cooldown_seconds: 90061 },
    },
    last_run_at: '2026-07-15T12:00:00Z',
    last_execution: autoRun('run-qqqq', 'auto-price-unquoted', { status: 'failed', error_message: 'boom', completed_at: '2026-07-15T12:00:00Z' }),
  }),
  autoRow('auto-zz', {
    name: 'Gauge watch', trigger_type: 'zz_probe', trigger_config: { gauge: 'g1', threshold: 3 },
    next_run_at: '2026-07-15T18:00:00Z',
  }),
];

const autoProbe = { rows: AUTO_ROWS as Record<string, unknown>[], sent: [] as { method: string; path: string; body: unknown }[], fetched: [] as string[] };

function automationAnswer(method: string, url: URL): { status: number; body: unknown } {
  const p = url.pathname;
  if (p === '/api/v1/workspaces/home') return { status: 200, body: { workspace_id: AUTO_HOME, name: 'Home' } };
  if (method !== 'GET') return { status: 200, body: { automation_id: 'auto-new' } };
  if (p === '/api/v1/automations') return { status: 200, body: { automations: autoProbe.rows, total: autoProbe.rows.length } };
  if (p === '/api/v1/automations/executions') return { status: 200, body: { executions: [], next_cursor: null } };
  if (p === '/api/v1/automations/delivery-options') return { status: 200, body: { enabled: false, apps: {}, workspace_id: null } };
  if (/^\/api\/v1\/automations\/[^/]+\/executions$/.test(p)) return { status: 200, body: { executions: [], total: 0 } };
  if (p.startsWith('/api/v1/workspaces')) return { status: 200, body: { workspaces: [{ workspace_id: PANEL_WS, name: 'Research' }], total: 1 } };
  return { status: 404, body: { detail: 'not here' } };
}

async function autoSettle(rounds = 6) {
  for (let i = 0; i < rounds; i += 1) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
  }
}

/** React's ids numbered by first use, and a crossfade caught mid-way read as one value. */
const autoHtml = (html: string) => stableIds(html).replace(/opacity: 0\.\d+(e-\d+)?;/g, 'opacity: <fading>;');

/** A bare automation the form reads, without what only the list carries. */
const formOf = <T,>(form: T) => form;

async function automationTables() {
  const { default: Automations } = await vi.importActual<typeof import('@/pages/Automations/Automations')>('@/pages/Automations/Automations');
  const { default: DateTimePicker } = await import('@/pages/Automations/components/DateTimePicker');
  const form = await import('@/pages/Automations/utils/form');
  const templates = await import('@/pages/Automations/utils/templates');
  const t = i18n.getFixedT('en-US');
  const rows = AUTO_ROWS as unknown as import('@/types/automation').Automation[];

  const realFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://localhost');
    const method = init?.method ?? 'GET';
    autoProbe.fetched.push(`${method} ${url.pathname}`);
    if (method !== 'GET') autoProbe.sent.push({ method, path: url.pathname, body: init?.body ? JSON.parse(String(init.body)) : null });
    const { status, body } = automationAnswer(method, url);
    return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
  }) as typeof fetch;
  automationProbe.on = true;
  vi.useFakeTimers({ toFake: ['Date'], now: AUTO_NOW });
  const out: Record<string, unknown> = {};
  const page = (at: string) => render(withShell(createElement(Automations), at));
  const sentSince = (from: number) => autoProbe.sent.slice(from);
  const byLabel = (root: ParentNode, label: string) => root.querySelector<HTMLElement>(`[aria-label="${label}"]`);
  try {
    // The feed and its rail, and each automation open in the manage view.
    autoProbe.rows = AUTO_ROWS;
    const feed = page('/automations?view=feed');
    await autoSettle(30);
    out.feed = autoHtml(feed.container.innerHTML);
    cleanup();

    const manage: Record<string, unknown> = {};
    const edits: Record<string, unknown> = {};
    for (const row of rows) {
      const view = page(`/automations?view=manage&id=${row.automation_id}`);
      await autoSettle();
      manage[row.automation_id] = autoHtml(view.container.innerHTML);
      const edit = [...view.container.querySelectorAll('button')].find((b) => b.textContent === t('automation:edit'));
      if (edit) {
        fireEvent.click(edit);
        await autoSettle();
        const pane = view.container.querySelector('.automation-form-pane');
        const more = view.container.querySelector<HTMLElement>('.automation-form-more-toggle');
        if (more) fireEvent.click(more);
        await autoSettle();
        const drawn = autoHtml(view.container.querySelector('.automation-form-pane')?.innerHTML ?? '');
        let sent: unknown = '<not submitted>';
        // A type nothing claims is drawn here but not submitted: what a save sends for it is
        // held by `createBodies` below, which records a throw instead of stopping the dump.
        if (row.trigger_type !== 'zz_probe' && pane) {
          const name = byLabel(view.container, t('common.name')) ?? view.container.querySelector<HTMLInputElement>('form input');
          if (name) fireEvent.change(name, { target: { value: `${row.name} (renamed)` } });
          const level = byLabel(view.container, t('automation:priceValue'));
          const at = autoProbe.sent.length;
          fireEvent.submit(view.container.querySelector('form')!);
          await autoSettle();
          sent = { renamed: sentSince(at) };
          if (level) {
            const at2 = autoProbe.sent.length;
            fireEvent.change(level, { target: { value: '300' } });
            fireEvent.submit(view.container.querySelector('form')!);
            await autoSettle();
            (sent as Record<string, unknown>).levelChanged = sentSince(at2);
          }
        }
        edits[row.automation_id] = { drawn, sent, hadMore: !!more };
      }
      cleanup();
    }
    out.manage = manage;
    out.edits = edits;

    // A new automation from each template the page offers, and from the blank start.
    const created: Record<string, unknown> = {};
    for (const id of [...templates.AUTOMATION_TEMPLATES.map((tpl) => tpl.id), 'nonexistent']) {
      const view = page(`/automations?view=manage&new=${id}`);
      await autoSettle();
      created[id] = autoHtml(view.container.querySelector('.automation-form-pane')?.innerHTML ?? '<no form>');
      cleanup();
    }
    out.created = created;

    // The blank form: each choice in the trigger picker, its editor and folded options, and a price alert sent.
    const blank = page('/automations?view=manage&new=custom');
    await autoSettle();
    const choices = [...blank.container.querySelectorAll<HTMLButtonElement>('.automation-trigger-option')];
    out.picker = choices.map((b) => ({ label: b.textContent, pressed: b.getAttribute('aria-pressed'), html: autoHtml(b.innerHTML) }));
    const more = blank.container.querySelector<HTMLElement>('.automation-form-more-toggle');
    if (more) fireEvent.click(more);
    const editors: Record<string, unknown> = {};
    for (const choice of choices) {
      fireEvent.click(choice);
      await autoSettle();
      editors[choice.textContent ?? ''] = {
        trigger: autoHtml(blank.container.querySelector('.automation-form-trigger')?.innerHTML ?? ''),
        more: autoHtml(blank.container.querySelector('.automation-form-more')?.innerHTML ?? ''),
      };
    }
    out.editors = editors;
    const priceChoice = choices.find((b) => b.textContent === t('automation:triggerPrice'));
    const sends: Record<string, unknown> = {};
    if (priceChoice) {
      fireEvent.click(priceChoice);
      await autoSettle();
      const at = autoProbe.sent.length;
      fireEvent.submit(blank.container.querySelector('form')!);
      await autoSettle();
      sends.emptyPrice = sentSince(at);
      const nameField = blank.container.querySelector<HTMLInputElement>('form input');
      if (nameField) fireEvent.change(nameField, { target: { value: 'AAPL alert' } });
      fireEvent.change(byLabel(blank.container, t('automation:priceSymbol'))!, { target: { value: 'aapl' } });
      fireEvent.change(byLabel(blank.container, t('automation:priceValue'))!, { target: { value: '250' } });
      await autoSettle();
      out.priceReadout = autoHtml(blank.container.querySelector('.automation-form-trigger')?.innerHTML ?? '');
      const instruction = blank.container.querySelector<HTMLTextAreaElement>('form textarea');
      if (instruction) fireEvent.change(instruction, { target: { value: 'Why did {symbol} move?' } });
      const at2 = autoProbe.sent.length;
      fireEvent.submit(blank.container.querySelector('form')!);
      await autoSettle();
      sends.price = sentSince(at2);
    }
    out.sends = sends;
    cleanup();

    // The templates the page offers, where each is offered, and the form each opens.
    autoProbe.rows = [];
    const empty = page('/automations?view=feed');
    await autoSettle(30);
    out.starters = autoHtml(empty.container.innerHTML);
    cleanup();
    autoProbe.rows = [AUTO_ROWS[1]].map((row) => ({ ...row, status: 'completed', next_run_at: null }));
    const quiet = page('/automations?view=feed');
    await autoSettle(30);
    out.quietRail = autoHtml(quiet.container.querySelector('.automations-rail')?.innerHTML ?? '');
    const menuButton = [...quiet.container.querySelectorAll('button')].find((b) => b.textContent?.includes(t('automation:newAutomation')));
    if (menuButton) {
      fireEvent.pointerDown(menuButton, { button: 0, ctrlKey: false });
      await autoSettle();
    }
    out.newMenu = autoHtml(document.querySelector('[role="menu"]')?.innerHTML ?? '<menu did not open>');
    cleanup();
    autoProbe.rows = AUTO_ROWS;

    out.templates = templates.AUTOMATION_TEMPLATES.map((tpl) => ({
      id: tpl.id, nameKey: tpl.nameKey, descriptionKey: tpl.descriptionKey, icon: iconName(tpl.icon), runsIn: tpl.runsIn, defaults: tpl.defaults,
    }));
    out.applied = Object.fromEntries(
      [...templates.AUTOMATION_TEMPLATES.map((tpl) => tpl.id), 'nonexistent'].map((id) => [
        id,
        templates.applyTemplate(id as Parameters<typeof templates.applyTemplate>[0], t, 'Asia/Tokyo'),
      ]),
    );

    // The moments a one-time run offers, in three zones.
    const moments: Record<string, string> = {};
    for (const tz of ['America/New_York', 'Europe/London', 'Asia/Tokyo']) {
      const picker = render(withShell(createElement(DateTimePicker, { value: '', onChange: () => {}, timeZone: tz }), '/automations'));
      const field = picker.container.querySelector('button');
      if (field) fireEvent.click(field);
      await autoSettle();
      moments[tz] = autoHtml(document.querySelector('.automation-moment-picks')?.outerHTML ?? '<closed>');
      cleanup();
    }
    out.moments = moments;

    // The form as data: its defaults, each automation read into it, its
    // verdicts, and the bodies it builds.
    out.initialForm = form.INITIAL_FORM;
    const forms = Object.fromEntries(rows.map((a) => [a.automation_id, form.automationToFormState(a, 'America/Chicago', AUTO_HOME)]));
    out.forms = forms;
    const base = { ...form.INITIAL_FORM, timezone: 'UTC', name: 'n', instruction: 'Do it.', place: PANEL_WS };
    type Form = typeof base;
    const samples: Record<string, Form> = {
      cron: { ...base, trigger_type: 'cron', cron_expression: '0 8 * * 1-5' },
      onceEmpty: { ...base, trigger_type: 'once' },
      oncePast: { ...base, trigger_type: 'once', next_run_at: '2026-07-14T10:00:00Z' },
      onceAhead: { ...base, trigger_type: 'once', next_run_at: '2026-07-16T10:00:00Z' },
      priceEmpty: { ...base, trigger_type: 'price' } as Form,
      priceAbove: formOf({ ...base, trigger_type: 'price', price_symbol: ' aapl ', price_value: '250' } as Form),
      priceBadSymbol: formOf({ ...base, trigger_type: 'price', price_symbol: 'TOO LONG SYM', price_value: '250' } as Form),
      priceZero: formOf({ ...base, trigger_type: 'price', price_symbol: 'AAPL', price_value: '0' } as Form),
      priceIndexPct: formOf({
        ...base, trigger_type: 'price', price_symbol: '^spx', price_condition_type: 'pct_change_below', price_value: '2',
        price_reference: 'day_open', price_retrigger_mode: 'recurring', price_cooldown_minutes: '300',
      } as Form),
      priceShortCooldown: formOf({
        ...base, trigger_type: 'price', price_symbol: 'NVDA', price_condition_type: 'pct_change_above', price_value: '5',
        price_retrigger_mode: 'recurring', price_cooldown_minutes: '30',
      } as Form),
      priceNoCooldown: formOf({ ...base, trigger_type: 'price', price_symbol: 'NVDA', price_value: '5', price_retrigger_mode: 'recurring' } as Form),
      cronUnfilledSymbol: { ...base, trigger_type: 'cron', instruction: 'Why did {symbol} move?' },
      cronFilledSymbol: formOf({ ...base, trigger_type: 'cron', instruction: 'Why did {symbol} move?', price_symbol: 'msft' } as Form),
      noPlace: { ...base, place: '' },
      allWorkspaces: { ...base, place: form.ALL_WORKSPACES },
      zz: { ...base, trigger_type: 'zz_probe' } as Form,
    };
    const tryOr = (run: () => unknown) => {
      try {
        return run();
      } catch (error) {
        return `<threw ${(error as Error).message}>`;
      }
    };
    out.validation = Object.fromEntries(Object.entries(samples).map(([name, f]) => [name, tryOr(() => form.validateForm(f, AUTO_NOW))]));
    out.createBodies = Object.fromEntries(Object.entries(samples).map(([name, f]) => [name, tryOr(() => form.formStateToPayload(f, PANEL_WS))]));
    const updates: Record<string, unknown> = {};
    for (const a of rows) {
      const opened = form.automationToFormState(a, 'America/Chicago', AUTO_HOME);
      updates[`${a.automation_id} renamed`] = tryOr(() => form.formStateToUpdatePayload({ ...opened, name: 'Renamed' }, opened, a, PANEL_WS));
      updates[`${a.automation_id} unchanged`] = tryOr(() => form.formStateToUpdatePayload(opened, opened, a, PANEL_WS));
      updates[`${a.automation_id} validate`] = tryOr(() => form.validateForm(opened, AUTO_NOW, opened));
    }
    const priceRow = rows.find((a) => a.automation_id === 'auto-price-unquoted')!;
    const priceOpened = form.automationToFormState(priceRow, 'UTC');
    for (const [name, patch] of Object.entries({
      symbol: { price_symbol: 'spx' },
      level: { price_value: '25' },
      condition: { price_condition_type: 'pct_change_above', price_value: '3', price_reference: 'day_open' },
      cooldown: { price_cooldown_minutes: '600' },
      oneShot: { price_retrigger_mode: 'one_shot' },
    })) {
      updates[`qqqq ${name}`] = tryOr(() => form.formStateToUpdatePayload({ ...priceOpened, ...patch } as Form, priceOpened, priceRow, PANEL_WS));
    }
    const cronRow = rows[0];
    const cronOpened = form.automationToFormState(cronRow, 'UTC');
    updates['cron schedule'] = tryOr(() => form.formStateToUpdatePayload({ ...cronOpened, cron_expression: '0 10 * * *' }, cronOpened, cronRow, PANEL_WS));
    updates['cron zone'] = tryOr(() => form.formStateToUpdatePayload(form.withZone(cronOpened, 'Asia/Tokyo'), cronOpened, cronRow, PANEL_WS));
    const onceRow = rows[1];
    const onceOpened = form.automationToFormState(onceRow, 'UTC');
    updates['once moved'] = tryOr(() => form.formStateToUpdatePayload({ ...onceOpened, next_run_at: '2026-07-21T09:00:00Z' }, onceOpened, onceRow, PANEL_WS));
    updates['once zone'] = tryOr(() => form.formStateToUpdatePayload(form.withZone(onceOpened, 'Asia/Tokyo'), onceOpened, onceRow, PANEL_WS));
    out.updateBodies = updates;
    out.changed = {
      priceSymbol: form.isFormChanged(priceOpened, { ...priceOpened, price_symbol: 'X' } as Form),
      none: form.isFormChanged(priceOpened, { ...priceOpened }),
    };
  } finally {
    vi.useRealTimers();
    automationProbe.on = false;
    globalThis.fetch = realFetch;
  }
  out.fetched = [...new Set(autoProbe.fetched)].sort();

  out.chat = await automationCards();
  out.introScenes = await introSceneDom();
  return out;
}

/** The chat's automation cards and their panels, for every trigger type. */
async function automationCards() {
  const { INLINE_ARTIFACT_MAP } = await import('@/pages/ChatAgent/components/charts/InlineArtifactCards');
  const { artifactPanel } = await import('@/pages/ChatAgent/components/charts/panelArtifacts');
  const { CardColumn } = await import('@/pages/ChatAgent/components/charts/TermCard');
  const { TermPanel } = await import('@/pages/ChatAgent/components/charts/TermPanel');
  const listed = AUTO_ROWS.map((row) => ({
    automation_id: row.automation_id, name: row.name, status: row.status, trigger_type: row.trigger_type,
    trigger_config: row.trigger_config, schedule: row.cron_expression ?? undefined, next_run_at: row.next_run_at ?? undefined,
  }));
  const samples: Record<string, Record<string, unknown>> = {
    list: { type: 'automations', mode: 'list', total: listed.length, automations: listed },
    ...Object.fromEntries(listed.map((automation) => [`detail ${automation.automation_id}`, {
      type: 'automations', mode: 'detail', automation: { ...automation, instruction: 'Watch it.', agent_mode: 'ptc' }, executions: [], total_executions: 0,
    }])),
    ...Object.fromEntries(listed.map((automation) => [`created ${automation.automation_id}`, { type: 'automations', mode: 'created', automation }])),
    badConfig: {
      type: 'automations', mode: 'detail', automation: { automation_id: 'x', name: 'Odd', status: 'active', trigger_type: 'price', trigger_config: { conditions: 'no' } },
    },
  };
  const out: Record<string, unknown> = {};
  vi.useFakeTimers({ toFake: ['Date'], now: AUTO_NOW });
  try {
    for (const [name, artifact] of Object.entries(samples)) {
      const Card = INLINE_ARTIFACT_MAP.automations;
      const drawn: Record<string, string> = {};
      try {
        drawn.card = autoHtml(render(withShell(createElement(CardColumn, null, createElement(Card, { artifact, onClick: () => {} })), '/chat/t/t1')).container.innerHTML);
      } catch (error) {
        drawn.card = `<threw ${(error as Error).message}>`;
      }
      cleanup();
      const Panel = artifactPanel(artifact);
      try {
        drawn.panel = Panel
          ? autoHtml(render(withShell(createElement(TermPanel, null, createElement(Panel, { data: artifact })), '/chat/t/t1')).container.innerHTML)
          : '<no panel>';
      } catch (error) {
        drawn.panel = `<threw ${(error as Error).message}>`;
      }
      cleanup();
      out[name] = drawn;
    }
  } finally {
    vi.useRealTimers();
  }
  return out;
}

/** The base intro scenes that draw a chart or an automation, at their last frame. */
async function introSceneDom() {
  const { chatScenes } = await import('@/pages/Onboarding/engine/introScenes/chat');
  const { threadFileScenes } = await import('@/pages/Onboarding/engine/introScenes/threadFiles');
  const { automationScenes } = await import('@/pages/Onboarding/engine/introScenes/automations');
  const scenes: Record<string, { Scene: ComponentType } | undefined> = {
    ...Object.fromEntries(Object.entries(chatScenes).map(([id, s]) => [`chat.${id}`, s])),
    ...Object.fromEntries(Object.entries(threadFileScenes).map(([id, s]) => [`threadFiles.${id}`, s])),
    ...Object.fromEntries(Object.entries(automationScenes).map(([id, s]) => [`automations.${id}`, s])),
  };
  const out: Record<string, string> = {};
  for (const [id, scene] of Object.entries(scenes)) {
    if (!scene) continue;
    try {
      out[id] = autoHtml(render(withShell(createElement(scene.Scene), '/chat')).container.innerHTML);
    } catch (error) {
      out[id] = `<threw ${(error as Error).message}>`;
    }
    cleanup();
  }
  return out;
}

// --- The app bridge: what a page in a frame may ask of the host, and every answer as the frame receives it. ---

const BRIDGE_NOW = Date.parse('2026-07-15T14:00:00Z');
const BRIDGE_PAGE = `${window.location.origin}/api/v1/files/app.html`;
/** An opaque frame: served HTML without allow-same-origin, which posts as 'null'. */
const BRIDGE_SANDBOX = 'allow-scripts';
const BRIDGE_GRANT = 'probe-app';
const BRIDGE_ALL = ['quotes', 'watchlists', 'news', 'brief', 'earnings', 'portfolio', 'threads'];

const bridgeNet = {
  fetched: [] as string[],
  sent: [] as unknown[],
  socket: [] as string[],
  sockets: [] as { onmessage: ((event: MessageEvent) => void) | null }[],
  grants: {} as Record<string, unknown>,
};

const bridgeFreshness = (label: string, latest: number) => ({
  label, measured: true, actual_latest: latest, expected_latest: latest, lag_s: label === 'live' ? 0 : 900, source: 'fmp', interval: null, closed: false,
});

const bridgeQuote = (symbol: string, over: Record<string, unknown> = {}) => ({
  symbol, name: `${symbol} Inc.`, price: 101.5, change: 1.25, change_percent: 1.247, previous_close: 100.25,
  open: 100.5, high: 102, low: 99.75, volume: 1234567, currency: 'USD', source: 'fmp', tier: 'delayed_15m',
  as_of: BRIDGE_NOW - 900_000, freshness: bridgeFreshness('delayed', BRIDGE_NOW - 900_000), ...over,
});

/** Daily bars 1 to 14 July at midnight UTC, and five-minute bars over the morning of the 15th. */
const bridgeBars = (daily: boolean) => Array.from({ length: daily ? 14 : 6 }, (_, i) => {
  const time = daily ? Date.UTC(2026, 6, 1 + i) : Date.UTC(2026, 6, 15, 13, 30 + 5 * i);
  return { time, open: 100 + i, high: 101 + i, low: 99 + i, close: 100.5 + i, volume: 1000 * (i + 1) };
});

function bridgeAnswer(method: string, url: URL, body: unknown): { status: number; body: unknown } {
  const p = url.pathname;
  const q = url.searchParams;
  if (p === '/ws/v1/market-data/status') return { status: 200, body: { enabled: true } };
  if (p === '/api/v1/users/me/preferences') {
    if (method === 'PUT') {
      const other = (body as { other_preference?: Record<string, unknown> } | null)?.other_preference ?? {};
      if (other.app_scopes) bridgeNet.grants = other.app_scopes as Record<string, unknown>;
    }
    return { status: 200, body: { other_preference: { app_scopes: bridgeNet.grants } } };
  }
  const snapshot = /^\/api\/v1\/market-data\/snapshots\/(stocks|indexes)$/.exec(p);
  if (snapshot) {
    const symbols = (q.get('symbols') ?? '').split(',').filter((s) => s && s !== 'ZZZZ');
    const rows = symbols.map((s) => (snapshot[1] === 'indexes'
      ? bridgeQuote(s, { name: `${s} index`, price: 5600.5, currency: null, tier: 'realtime', freshness: bridgeFreshness('live', BRIDGE_NOW - 1000) })
      : bridgeQuote(s)));
    return { status: 200, body: { snapshots: rows, count: rows.length } };
  }
  const bars = /^\/api\/v1\/market-data\/(daily|intraday)\/(stocks|indexes)\/([^/]+)$/.exec(p);
  if (bars) {
    if (bars[3] === 'FAIL') return { status: 502, body: { detail: 'vendor down' } };
    return { status: 200, body: { data: bridgeBars(bars[1] === 'daily'), freshness: bridgeFreshness('delayed', BRIDGE_NOW - 900_000) } };
  }
  if (p === '/api/v1/market-data/profiles') {
    const nvda = { symbol: 'NVDA', name: 'NVIDIA', sector: 'Technology', industry: 'Semiconductors', marketCap: 4.2e12, currency: 'USD', exchange: 'NASDAQ', country: 'US' };
    return { status: 200, body: { results: { NVDA: nvda }, errors: { AMD: 'vendor timeout' } } };
  }
  if (p === '/api/v1/users/me/watchlists') {
    return { status: 200, body: { watchlists: [{ watchlist_id: 'wl-1', name: 'Core' }, { watchlist_id: 'wl-2', name: null }, 'junk'] } };
  }
  const items = /^\/api\/v1\/users\/me\/watchlists\/([^/]+)\/items$/.exec(p);
  if (items) return { status: 200, body: { items: items[1] === 'wl-1' ? [{ symbol: 'AAPL', name: 'Apple' }, { symbol: 'MSFT' }] : [] } };
  if (p === '/api/v1/news') {
    return {
      status: 200,
      body: {
        results: [
          { id: 'n1', title: 'Chips rally', article_url: 'https://example.com/n1', source: { name: 'Wire' }, published_at: '2026-07-15T12:00:00Z', tickers: ['NVDA'], image_url: null },
          { id: 2, title: null, source: 'Desk', tickers: 'AAPL' },
        ],
        count: 2,
        next_cursor: null,
      },
    };
  }
  if (p === '/api/v1/insights/today') {
    return {
      status: 200,
      body: {
        insights: [
          { market_insight_id: 'i1', type: 'pre_market', headline: 'Futures flat', summary: 'Quiet open.', completed_at: '2026-07-15T12:30:00Z' },
          { market_insight_id: 'i2', type: 'personalized', headline: 'Your NVDA position', summary: null, completed_at: null },
        ],
      },
    };
  }
  if (p === '/api/v1/calendar/earnings') {
    return {
      status: 200,
      body: {
        data: [
          { symbol: 'MSFT', date: '2026-07-18', time: 'amc', epsEstimated: '3.1', revenueEstimated: 7e10 },
          { symbol: 'AAPL', date: '2026-07-16', time: null, epsEstimated: 1.5, revenueEstimated: null },
          { symbol: 'SHOP.TO', date: '2026-07-16', time: 'bmo', epsEstimated: 0.4, revenueEstimated: 2e9 },
        ],
        count: 3,
      },
    };
  }
  if (p === '/api/v1/users/me/portfolio') {
    return {
      status: 200,
      body: { holdings: [{ symbol: 'NVDA', name: 'NVIDIA', quantity: '10', average_cost: 120.5, currency: 'USD', account_name: 'Brokerage' }, { symbol: 'AAPL' }] },
    };
  }
  if (p === '/api/v1/threads') {
    return {
      status: 200,
      body: { threads: [{ thread_id: 't1', title: 'NVDA notes', workspace_id: 'w1', updated_at: '2026-07-15T13:00:00Z' }, { thread_id: 't2', workspace_id: 'w2' }], total: 2 },
    };
  }
  return { status: 404, body: { detail: 'not here' } };
}

/** A socket that opens at once and keeps what is sent on it. */
class BridgeSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  readyState = 0;
  onopen: ((event: Event) => void) | null = null;
  onmessage: ((event: MessageEvent) => void) | null = null;
  onclose: ((event: CloseEvent) => void) | null = null;
  onerror: ((event: Event) => void) | null = null;
  constructor(url: string) {
    bridgeNet.socket.push(`open ${new URL(url, 'http://localhost').pathname}`);
    bridgeNet.sockets.push(this);
    setTimeout(() => {
      this.readyState = 1;
      this.onopen?.(new Event('open'));
    }, 0);
  }
  send(data: string) { bridgeNet.socket.push(`send ${data}`); }
  close() { this.readyState = 3; }
  addEventListener() {}
  removeEventListener() {}
}

let bridgeAt: unknown = null;
function BridgeLocation() {
  const { pathname, search, state } = useLocation();
  useEffect(() => {
    bridgeAt = { path: pathname + search, state: state ?? null };
  });
  return null;
}

async function bridgeSettle(rounds = 8) {
  for (let i = 0; i < rounds; i += 1) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 25));
    });
  }
}

/** What the frame was sent, the kit's strings counted rather than copied. */
function bridgeMessage(msg: Record<string, unknown>): Record<string, unknown> {
  const out = { ...msg };
  if (out.strings && typeof out.strings === 'object') out.strings = `<${Object.keys(out.strings).length} kit strings>`;
  if (out.theme && typeof out.theme === 'object') out.theme = { mode: (out.theme as { mode: string }).mode, vars: Object.keys((out.theme as { vars: object }).vars).length };
  return out;
}

async function bridgeFrame(grantKey: string | null) {
  const { AppBridge } = await import('@/lib/appBridge/AppBridge');
  const frame = document.createElement('iframe');
  frame.tabIndex = 0;
  document.body.appendChild(frame);
  const posted: Record<string, unknown>[] = [];
  frame.contentWindow!.postMessage = ((msg: Record<string, unknown>) => { posted.push(msg); }) as Window['postMessage'];
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const frameRef = { current: frame };
  const view = render(createElement(
    QueryClientProvider,
    { client: queryClient },
    createElement(
      MemoryRouter,
      { initialEntries: ['/dashboard/custom'] },
      createElement(AppBridge, { frameRef, src: BRIDGE_PAGE, sandbox: BRIDGE_SANDBOX, grantKey }),
      createElement(BridgeLocation),
    ),
  ));
  const send = (data: Record<string, unknown>) => act(() => {
    window.dispatchEvent(new MessageEvent('message', { data: { la: 1, doc: 'doc-1', ...data }, origin: 'null', source: frame.contentWindow }));
  });
  const since = (from: number) => posted.slice(from).map(bridgeMessage);
  const done = () => {
    view.unmount();
    frame.remove();
  };
  return { frame, posted, view, send, since, done };
}

/** One call in a session that asked for every scope with both ask-first ones granted, and what reached the network for it. */
async function bridgeCall(type: 'req' | 'sub', method: string, params: Record<string, unknown>, rounds = 8) {
  const bridge = await bridgeFrame(BRIDGE_GRANT);
  await bridgeSettle(2);
  await bridge.send({ type: 'hello', scopes: BRIDGE_ALL });
  await bridgeSettle(2);
  const at = bridge.posted.length;
  const fetchedAt = bridgeNet.fetched.length;
  await bridge.send({ type, id: 7, method, params });
  await bridgeSettle(rounds);
  const out = { frames: bridge.since(at), fetched: bridgeNet.fetched.slice(fetchedAt) };
  bridge.done();
  return out;
}

const BRIDGE_CALLS: Record<string, { valid: Record<string, unknown>; invalid?: Record<string, unknown> }> = {
  'quotes.get': { valid: { symbols: ['aapl', 'MSFT', 'ZZZZ', 'aapl'] }, invalid: { symbols: 'AAPL,not a ticker' } },
  'bars.get': { valid: { symbol: 'aapl', interval: '1day', from: '2026-07-03', to: '2026-07-06' }, invalid: { symbol: 'AAPL', interval: '2min' } },
  'bars.batch': { valid: { symbols: ['AAPL', 'FAIL', 'SPX'], interval: '5min' }, invalid: { symbols: [], interval: '5min' } },
  'profiles.get': { valid: { symbols: ['NVDA', 'AMD'] }, invalid: { symbols: 42 } },
  'quotes.stream': { valid: { symbols: ['AAPL'] }, invalid: { symbols: [] } },
  'watchlists.list': { valid: {} },
  'news.list': { valid: { tickers: ['nvda'], limit: 2 }, invalid: { tickers: ['not a ticker'] } },
  'brief.today': { valid: {} },
  'earnings.calendar': { valid: { from: '2026-07-15', to: '2026-07-20' }, invalid: { from: 'July 15' } },
  'portfolio.holdings': { valid: {} },
  'threads.recent': { valid: { limit: 3 } },
};

async function bridgeTables() {
  const protocol = await import('@/lib/appBridge/protocol');
  const methods = await import('@/lib/appBridge/methods');
  const { ConsentBar } = await import('@/lib/appBridge/ConsentBar');
  const out: Record<string, unknown> = {};

  const realFetch = globalThis.fetch;
  const realSocket = globalThis.WebSocket;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://localhost');
    const method = init?.method ?? 'GET';
    const body = init?.body ? JSON.parse(String(init.body)) : null;
    bridgeNet.fetched.push(`${method} ${url.pathname}${url.search}${body ? ` ${JSON.stringify(body)}` : ''}`);
    if (method !== 'GET') bridgeNet.sent.push({ method, path: url.pathname, body });
    const answer = bridgeAnswer(method, url, body);
    return new Response(JSON.stringify(answer.body), { status: answer.status, headers: { 'content-type': 'application/json' } });
  }) as typeof fetch;
  globalThis.WebSocket = BridgeSocket as unknown as typeof WebSocket;
  vi.useFakeTimers({ toFake: ['Date'], now: BRIDGE_NOW });
  Object.defineProperty(navigator, 'userActivation', { value: { isActive: true }, configurable: true });
  const t = i18n.getFixedT('en-US');
  const language = i18n.language;
  try {
    // The scopes in order, which ask first, and each one's words in the consent bar in both languages.
    const scopes: Record<string, unknown>[] = [];
    for (const scope of protocol.SCOPES) {
      const words: Record<string, string> = {};
      for (const locale of ['en-US', 'zh-CN']) {
        await act(async () => { await i18n.changeLanguage(locale); });
        const bar = render(createElement(ConsentBar, { subject: 'app', pending: [scope], visible: true, onAllow: () => {}, onDismiss: () => {} }));
        words[locale] = bar.container.textContent ?? '';
        cleanup();
      }
      await act(async () => { await i18n.changeLanguage(language); });
      scopes.push({ scope, askFirst: protocol.ASK_FIRST.has(scope), words });
    }
    out.scopes = scopes;
    out.protocolVersion = protocol.PROTOCOL_VERSION;

    out.methods = Object.entries(methods.METHODS).map(([name, entry]) => ({ name, scope: entry.scope, kind: entry.kind }));
    out.ownKeysOnly = ['toString', 'constructor', '__proto__', 'hasOwnProperty'].map((name) => methods.methodEntry(name));

    // Each method called as it should be and as it should not, and as the kind it is not.
    const calls: Record<string, unknown> = {};
    bridgeNet.grants = { [BRIDGE_GRANT]: ['portfolio', 'threads'] };
    for (const [name, { valid, invalid }] of Object.entries(BRIDGE_CALLS)) {
      const kind = methods.METHODS[name as keyof typeof methods.METHODS]?.kind;
      const right = kind === 'stream' ? 'sub' : 'req';
      const wrong = kind === 'stream' ? 'req' : 'sub';
      calls[name] = {
        valid: await bridgeCall(right, name, valid, kind === 'stream' ? 16 : 8),
        invalid: invalid ? await bridgeCall(right, name, invalid) : null,
        asOtherKind: await bridgeCall(wrong, name, valid),
      };
    }
    out.calls = calls;

    // One session asking twice: what the cache answers without the network.
    {
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      await bridge.send({ type: 'hello', scopes: BRIDGE_ALL });
      await bridgeSettle(2);
      const twice: Record<string, unknown> = {};
      for (const [name, { valid }] of Object.entries(BRIDGE_CALLS)) {
        if (methods.METHODS[name as keyof typeof methods.METHODS]?.kind === 'stream') continue;
        const first = bridgeNet.fetched.length;
        await bridge.send({ type: 'req', id: `${name}-first`, method: name, params: valid });
        await bridgeSettle(8);
        const fetchedAt = bridgeNet.fetched.length;
        const at = bridge.posted.length;
        await bridge.send({ type: 'req', id: `${name}-again`, method: name, params: valid });
        await bridgeSettle(8);
        twice[name] = { first: fetchedAt - first, frames: bridge.since(at).length, fetched: bridgeNet.fetched.slice(fetchedAt) };
      }
      out.askedAgain = twice;
      bridge.done();
    }

    // Refusals: an unknown method, a scope not granted, a scope not declared, a scope this build lacks.
    const refusals: Record<string, unknown> = {};
    bridgeNet.grants = {};
    {
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      let at = bridge.posted.length;
      await bridge.send({ type: 'hello', scopes: ['news', 'portfolio', 'zz_gauges', 7, 'news'] });
      await bridgeSettle(2);
      refusals.helloWithUnknownScope = bridge.since(at);
      for (const [label, method] of [['unknownMethod', 'gauges.read'], ['notGranted', 'portfolio.holdings'], ['notDeclared', 'quotes.get'], ['notDeclaredThreads', 'threads.recent']] as const) {
        at = bridge.posted.length;
        await bridge.send({ type: 'req', id: label, method, params: { symbols: ['AAPL'] } });
        await bridgeSettle(4);
        refusals[label] = bridge.since(at);
      }
      at = bridge.posted.length;
      await bridge.send({ type: 'sub', id: 'unknownStream', method: 'gauges.stream', params: {} });
      await bridgeSettle(4);
      refusals.unknownStream = bridge.since(at);
      bridge.done();
    }
    out.refusals = refusals;

    // A stream's first frames: its answer, then each quote as the page's rows hold it, and what went over the socket.
    {
      bridgeNet.grants = { [BRIDGE_GRANT]: ['portfolio', 'threads'] };
      const socketAt = bridgeNet.socket.length;
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      await bridge.send({ type: 'hello', scopes: BRIDGE_ALL });
      await bridgeSettle(2);
      const at = bridge.posted.length;
      await bridge.send({ type: 'sub', id: 's-stocks', method: 'quotes.stream', params: { symbols: ['AAPL', 'MSFT'] } });
      await bridge.send({ type: 'sub', id: 's-index', method: 'quotes.stream', params: { symbols: 'SPX', kind: 'index' } });
      await bridgeSettle(20);
      const first = bridge.since(at);
      const tickAt = bridge.posted.length;
      const tick = { type: 'aggregate', symbol: 'AAPL', data: { o: 101, h: 103, l: 100, c: 102.75, v: 500, s: BRIDGE_NOW - 1000 } };
      await act(async () => {
        for (const socket of bridgeNet.sockets) socket.onmessage?.(new MessageEvent('message', { data: JSON.stringify(tick) }));
      });
      await bridgeSettle(6);
      const afterTick = bridge.since(tickAt);
      const unsubAt = bridge.posted.length;
      await bridge.send({ type: 'unsub', id: 's-stocks' });
      await bridgeSettle(6);
      out.stream = { first, afterTick, afterUnsub: bridge.since(unsubAt), socket: bridgeNet.socket.slice(socketAt) };
      bridge.done();
      await bridgeSettle(2);
      (out.stream as Record<string, unknown>).socketAfterUnmount = bridgeNet.socket.slice(socketAt);
    }

    // An open of each kind of target, from a click in the frame, and where the page went.
    const opens: Record<string, unknown> = {};
    for (const [label, target] of Object.entries({
      threadInWorkspace: { thread: 't 1', workspace: 'w1' },
      thread: { thread: 't1' },
      workspace: { workspace: 'w/1' },
      symbol: { symbol: 'brk.b' },
      symbolAndThread: { symbol: 'AAPL', thread: 't9' },
      unknown: { gauge: 'g1' },
      empty: {},
      notObject: 'AAPL',
    })) {
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      await bridge.send({ type: 'hello', scopes: ['news'] });
      await bridgeSettle(1);
      bridgeAt = null;
      act(() => { bridge.frame.focus(); });
      await bridgeSettle(1);
      const before = JSON.stringify(bridgeAt);
      await bridge.send({ type: 'open', target });
      await bridgeSettle(2);
      opens[label] = JSON.stringify(bridgeAt) === before ? '<stayed>' : bridgeAt;
      bridge.done();
    }
    out.opens = opens;

    // The consent bar a page asking three scopes gets, before and after Allow.
    {
      bridgeNet.grants = { other: ['portfolio'] };
      const sentAt = bridgeNet.sent.length;
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      const at = bridge.posted.length;
      await bridge.send({ type: 'hello', scopes: ['quotes', 'portfolio', 'threads'] });
      await bridgeSettle(2);
      const welcome = bridge.since(at);
      const drawn = stableIds(bridge.view.container.innerHTML);
      await act(async () => { await new Promise((resolve) => setTimeout(resolve, 700)); });
      const armed = stableIds(bridge.view.container.innerHTML);
      const allow = [...bridge.view.container.querySelectorAll('button')].find((b) => b.textContent === t('appBridge.allow'));
      const afterAt = bridge.posted.length;
      if (allow) fireEvent.click(allow);
      await bridgeSettle(10);
      out.consent = {
        welcome,
        drawn,
        armed,
        afterAllow: { frames: bridge.since(afterAt), drawn: stableIds(bridge.view.container.innerHTML), saved: bridgeNet.sent.slice(sentAt) },
      };
      bridge.done();
      for (const subject of ['app', 'page'] as const) {
        const bar = render(createElement(ConsentBar, { subject, pending: ['quotes', 'portfolio', 'threads'] as never, visible: true, onAllow: () => {}, onDismiss: () => {} }));
        (out.consent as Record<string, unknown>)[`bar.${subject}`] = stableIds(bar.container.innerHTML);
        cleanup();
      }
    }

    // A stored grant of a scope the build may not know is read and written back as it was.
    {
      bridgeNet.grants = { [BRIDGE_GRANT]: ['zz_gauges', 'portfolio'], other: ['zz_gauges'] };
      const sentAt = bridgeNet.sent.length;
      const bridge = await bridgeFrame(BRIDGE_GRANT);
      await bridgeSettle(2);
      const at = bridge.posted.length;
      await bridge.send({ type: 'hello', scopes: ['portfolio', 'threads', 'zz_gauges'] });
      await bridgeSettle(2);
      const welcome = bridge.since(at);
      await act(async () => { await new Promise((resolve) => setTimeout(resolve, 700)); });
      const allow = [...bridge.view.container.querySelectorAll('button')].find((b) => b.textContent === t('appBridge.allow'));
      if (allow) fireEvent.click(allow);
      await bridgeSettle(10);
      out.storedUnknownGrant = { welcome, saved: bridgeNet.sent.slice(sentAt) };
      bridge.done();
    }
  } finally {
    globalThis.fetch = realFetch;
    globalThis.WebSocket = realSocket;
    vi.useRealTimers();
    Reflect.deleteProperty(navigator, 'userActivation');
    await act(async () => { await i18n.changeLanguage(language); });
  }
  return out;
}

// --- Copy whose wording a build with no pack replaces, and the screens and lists beside it. ---

/** Every string a pack rewords in base's catalogs, by key as base code reads it. */
const REWORDED = [
  'commandPalette:palette.label',
  'commandPalette:palette.placeholder',
  'settings:menubar.signedOut.body',
  'workspace.cosStarter1',
  'workspace.cosStarter2',
  'workspace.cosStarter3',
  'onboarding.gettingStarted.tasks.firstChat.desc',
  'welcome:onboarding.welcome.agent.proactivity.when_needed.desc',
  'sharedWorkspace.create.namePlaceholder',
  'chatView:report.thumbs.categories.wrongTicker',
  'automation:tagline',
  'automation:namePlaceholder',
  'settings:desktop.menubarIconDesc',
  'settings:desktop.notifyWakeup',
  'settings:desktop.notifyWakeupDesc',
  'settings:desktop.notifyStartedDesc',
] as const;

/**
 * Every key of every catalog, base and pack-merged, through the app's own
 * instance with nothing passed, so a value the catalog spells with a variable
 * the instance fills in (`{{brand}}`) is held to what the screen shows.
 */
async function renderedCopy(): Promise<Record<string, Record<string, Record<string, string>>>> {
  const { catalogs } = await catalogsAsLoaded();
  const out: Record<string, Record<string, Record<string, string>>> = {};
  for (const [lng, namespaces] of Object.entries(catalogs)) {
    out[lng] = {};
    for (const [ns, strings] of Object.entries(namespaces)) {
      const t = i18n.getFixedT(lng, ns);
      out[lng][ns] = Object.fromEntries(Object.keys(strings).map((key) => [key, String(t(key))]));
    }
  }
  return out;
}

async function copyTables(): Promise<Record<string, unknown>> {
  const strings: Record<string, Record<string, string>> = {};
  for (const locale of ['en-US', 'zh-CN']) {
    const t = i18n.getFixedT(locale);
    strings[locale] = Object.fromEntries(REWORDED.map((key) => [key, t(key)]));
  }
  // The shell's tables draw it as nothing; here it is the screen itself.
  const { default: PageLoading } = await vi.importActual<typeof import('@/components/PageLoading/PageLoading')>('@/components/PageLoading/PageLoading');
  const loading: Record<string, string> = {};
  for (const variant of ['screen', 'pane'] as const) {
    const { container } = render(createElement(PageLoading, { variant }));
    loading[variant] = container.innerHTML;
    cleanup();
  }
  const { ISSUE_CATEGORIES } = await import('@/pages/ChatAgent/components/thumbDownCategories');
  return { language: i18n.language, strings, loading, feedbackCategories: ISSUE_CATEGORIES };
}
