import { Suspense, useEffect, type ReactNode } from 'react';
import { Routes, Route, Navigate, useLocation } from 'react-router';
import type { QueryClient } from '@tanstack/react-query';
import PageLoading from '@/components/PageLoading/PageLoading';
import { isFeatureEnabled, useFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useSyncUserLocale } from '@/hooks/useSyncUserLocale';
import { ContextOverflowPill } from '@/components/ui/ContextOverflowPill';
import NetworkBanner from '@/components/NetworkBanner/NetworkBanner';
import RulesUnknownBanner from '@/components/organization/RulesUnknownBanner';
import ClaudeCodeAnnouncement from '@/components/ClaudeCodeAnnouncement/ClaudeCodeAnnouncement';
import { StaleBuildBoundary } from '@/components/StaleBuildBoundary';
import { lazyWithMotion, preloadableLazy } from '@/lib/lazyWithMotion';
import { OPENING_SECTION, PACK_ROUTES, turnAwayPathFor, warmOrderFor, type AppSection, type BaseSection } from '@/lib/appRoutes';
import { whenIdle } from '@/lib/whenIdle';
import { usePreferencesSync } from '@/lib/preferencesChannel';
import { withCopy } from '@/i18n';
import { preloadChatRoute } from '@/pages/ChatAgent/routePrefetch';

const pluginsChunk = withCopy(() => import('../../pages/Plugins/Plugins'), ['chatView', 'mcp', 'models', 'org', 'plugins', 'settings', 'vault']);
// The knowledge bases and the files shared with the person are read in the
// Drive, so its page carries their copy.
const driveChunk = withCopy(() => import('../../pages/Drive/Drive'), [
  'chatView', 'drive', 'filePanel', 'knowledge', 'mcp', 'pageViewer', 'toolArtifact', ...__PACK_COPY_SHARE_PAGE__,
]);

// Chunk thunks shared by the lazy components and preloadRouteChunk — import()
// is deduped by the module system, so a preload and the lazy mount share one
// network fetch. Keyed by every section `BASE_SECTIONS` names, and a pack's
// routes bring their own, so a link the chat routes in place always has a page.
const routeChunks = {
  chat: withCopy(() => import('../../pages/ChatAgent/ChatAgent'), [
    'automation', 'bots', 'chatView', 'computers', 'filePanel', 'mcp', 'models', 'org', 'pageViewer', 'plugins', 'settings', 'setup', 'toolArtifact', 'welcome', 'workspaces', ...__PACK_COPY_CHAT__,
  ]),
  automations: withCopy(() => import('../../pages/Automations/Automations'), [
    'automation', 'chatView', 'computers', 'mcp', 'models', 'org', 'settings', ...__PACK_COPY_AUTOMATIONS__,
  ]),
  // The knowledge base's former addresses, which forward to the Drive.
  knowledge: driveChunk,
  library: driveChunk,
  drive: driveChunk,
  plugins: pluginsChunk,
  settings: withCopy(() => import('../../pages/Settings/Settings'), [
    'chatView', 'computers', 'filePanel', 'models', 'org', 'pageViewer', 'settings', 'setup', 'welcome', ...__PACK_COPY_SETTINGS__,
  ]),
  // Alias so preloading /connectors (the legacy path) warms the right chunk.
  connectors: pluginsChunk,
  shared: withCopy(() => import('../../pages/SharedChat/SharedInApp'), [...__PACK_COPY_SHARE_PAGE__]),
} satisfies Record<BaseSection, () => Promise<unknown>>;

const ChatAgent = lazyWithMotion(routeChunks.chat);
const Automations = lazyWithMotion(routeChunks.automations);
const Drive = lazyWithMotion(routeChunks.drive);
// The knowledge base's former addresses, which read the bases to forward into the Drive.
const KnowledgeRedirect = preloadableLazy(() => import('../../pages/Knowledge/KnowledgeRedirect'));

/**
 * A page that exists only where its feature is on for the user: the
 * Drive, and the knowledge bases in it. Anywhere else its address is
 * unknown and goes where every unknown one goes.
 */
export function FeatureRoute({ features, children }: { features: readonly string[]; children: ReactNode }) {
  const { data, isPending } = useFeatures();
  const away = turnAwayPathFor(useServerPacks(), useLocation().pathname);
  if (isPending) return <PageLoading variant="pane" />;
  return features.every((f) => isFeatureEnabled(data, f)) ? children : <Navigate to={away} replace />;
}

const KNOWLEDGE_FEATURES = ['org_library', 'drive'] as const;

/** An address no route of the app takes, or none of a pack the server runs. */
export function UnknownAddress() {
  return <Navigate to={turnAwayPathFor(useServerPacks(), useLocation().pathname)} replace />;
}
const Plugins = lazyWithMotion(routeChunks.plugins);
// A bot's settings, under /chat so the sidebar keeps its place and the pane
// does not re-animate between a bot's chat and its settings.
const BotSettings = lazyWithMotion(withCopy(() => import('../../pages/Bots/BotSettings'), ['bots', 'chatView', 'models', 'org', 'settings', 'workspaces']));
const SharedBotSettings = lazyWithMotion(withCopy(() => import('../../pages/Bots/SharedBotSettings'), ['bots', 'chatView', 'models', 'org', 'settings', 'workspaces']));
const BotCalls = lazyWithMotion(withCopy(() => import('../../pages/Bots/BotCalls'), ['bots', 'chatView', 'computers', 'filePanel', 'models', 'org', 'workspaces']));
const Settings = lazyWithMotion(routeChunks.settings);
const SharedInApp = lazyWithMotion(routeChunks.shared);

/** Each pack route's page, made once here as the base pages are above. */
const packPages = PACK_ROUTES.map((route) => ({
  ...route,
  Page: route.motion === false ? preloadableLazy(route.load) : lazyWithMotion(route.load),
}));

/** The knowledge base's former addresses: the redirect, and the Drive it lands on. */
const warmKnowledgeRedirect = () =>
  Promise.all([KnowledgeRedirect.preload(), Drive.preload()]).then((warmed) => warmed.every(Boolean));

// What a preload warms for each section: the page itself, not only its chunk,
// so a page warmed ahead renders on its first mount rather than behind the
// pane's spinner (see lib/lazyWithMotion).
const basePreloads = {
  chat: ChatAgent.preload,
  automations: Automations.preload,
  knowledge: warmKnowledgeRedirect,
  library: warmKnowledgeRedirect,
  drive: Drive.preload,
  plugins: Plugins.preload,
  settings: Settings.preload,
  connectors: Plugins.preload,
  shared: SharedInApp.preload,
} satisfies Record<BaseSection, () => Promise<unknown>>;

const routePreloads: Readonly<Record<AppSection, () => Promise<boolean>>> = {
  ...basePreloads,
  ...Object.fromEntries(packPages.map(({ section, Page }) => [section, Page.preload])),
};

/** Start downloading the chunk for `pathname` without rendering it, so the
 * shell can warm the target route while the /users/me gate is still
 * resolving instead of serializing the two network legs. Unknown segments
 * warm the opening page's chunk (the catch-all redirect's target). */
export function preloadRouteChunk(pathname: string, queryClient: QueryClient): void {
  const segment = pathname.split('/')[1] || OPENING_SECTION;
  void (routePreloads[segment] ?? routePreloads[OPENING_SECTION])();
  if (segment === 'chat') preloadChatRoute(pathname, queryClient);
}

const WARM_IDLE_TIMEOUT_MS = 2000;

/** Warms every section's chunk once the shell is idle, one at a time so none
 * competes with what the page in view is still loading. A bot's settings and
 * calls come last, where there are bots: they open inside the chat's section, so cold
 * they would put the pane's loader over a chat already on screen. */
function useWarmSections(): void {
  const order = warmOrderFor(useServerPacks());
  const bots = useFeatureEnabled('bots');
  const workspaceBots = useFeatureEnabled('workspace_bots');
  useEffect(() => {
    let cancelled = false;
    let cancelWait = () => {};
    const idle = (run: () => void) => {
      cancelWait = whenIdle(run, { timeout: WARM_IDLE_TIMEOUT_MS, fallbackMs: WARM_IDLE_TIMEOUT_MS });
    };
    const preloads = order.map((section) => routePreloads[section]);
    if (bots) preloads.push(BotSettings.preload);
    if (bots && workspaceBots) preloads.push(SharedBotSettings.preload, BotCalls.preload);
    const warm = (i: number) => {
      if (cancelled || i >= preloads.length) return;
      void preloads[i]().then(() => idle(() => warm(i + 1)));
    };
    idle(() => warm(0));
    return () => {
      cancelled = true;
      cancelWait();
    };
  }, [order, bots, workspaceBots]);
}

/** Permanent alias for the pre-rename Connectors page. Keeps search + hash:
 * OAuth `return_to` values persisted before the rename (Redis ConnectState,
 * 600s TTL) still land on `/connectors?mcp_connected=…` and must reach the
 * page that renders the toast. */
export function LegacyConnectorsRedirect() {
  const { search, hash } = useLocation();
  return <Navigate to={`/plugins${search}${hash}`} replace />;
}

function Main() {
  const location = useLocation();
  useSyncUserLocale();
  usePreferencesSync();
  useWarmSections();
  // A pack the server does not run has no pages here: its addresses go where unknown ones go.
  const offered = useServerPacks();
  // Leave the previous section immediately, even if the next one suspends.
  // Chat subroutes and viewport changes keep their mounted state.
  const pageKey = location.pathname.split('/')[1] || OPENING_SECTION;

  const routes = (
    <Suspense key={pageKey} fallback={<PageLoading variant="pane" />}>
      <StaleBuildBoundary variant="pane">
        <Routes location={location}>
          <Route path="/chat" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId/:taskId" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId" element={<ChatAgent />} />
          <Route path="/chat/:workspaceId" element={<ChatAgent />} />
          <Route path="/chat/bots/:botId" element={<FeatureRoute features={['bots']}><BotSettings /></FeatureRoute>} />
          <Route path="/chat/bots/:botId/calls" element={<FeatureRoute features={['bots', 'workspace_bots']}><BotCalls /></FeatureRoute>} />
          <Route path="/chat/workspace-bots/:botId" element={<FeatureRoute features={['bots', 'workspace_bots']}><SharedBotSettings /></FeatureRoute>} />
          <Route path="/automations" element={<Automations />} />
          {/* The knowledge bases are kept in the Drive: neither is reachable without both. */}
          <Route path="/knowledge" element={<FeatureRoute features={KNOWLEDGE_FEATURES}><KnowledgeRedirect /></FeatureRoute>} />
          <Route path="/library" element={<FeatureRoute features={KNOWLEDGE_FEATURES}><KnowledgeRedirect /></FeatureRoute>} />
          <Route path="/drive" element={<FeatureRoute features={['drive']}><Drive /></FeatureRoute>} />
          <Route path="/plugins" element={<Plugins />} />
          <Route path="/connectors" element={<LegacyConnectorsRedirect />} />
          <Route path="/settings" element={<Settings />} />
          <Route path="/shared/:shareToken" element={<SharedInApp />} />
          {packPages.flatMap(({ pack, paths, feature, Page }) =>
            !offered.has(pack) ? [] : paths.map((path) => (
              <Route
                key={path}
                path={path}
                element={feature ? <FeatureRoute features={[feature]}><Page /></FeatureRoute> : <Page />}
              />
            )),
          )}
          <Route path="*" element={<UnknownAddress />} />
        </Routes>
      </StaleBuildBoundary>
    </Suspense>
  );

  return (
    <div className="main">
      <NetworkBanner />
      <RulesUnknownBanner />
      <ClaudeCodeAnnouncement />
      {/* Keep the route mounted across resizes. It must shrink under banners,
          and the mobile dashboard needs a flex column to constrain its height. */}
      <div className="h-full min-h-0 max-md:flex max-md:flex-col">
        {routes}
      </div>
      <ContextOverflowPill />
    </div>
  );
}

export default Main;
