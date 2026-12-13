import { Suspense, useEffect, type ReactNode } from 'react';
import { Routes, Route, Navigate, useLocation } from 'react-router';
import type { QueryClient } from '@tanstack/react-query';
import PageLoading from '@/components/PageLoading/PageLoading';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useIsMobile } from '@/hooks/useIsMobile';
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

const pluginsChunk = withCopy(() => import('../../pages/Plugins/Plugins'), ['mcp', 'plugins', 'settings', 'vault']);
// The knowledge bases are read in the Drive, so its page carries their copy.
const driveChunk = withCopy(() => import('../../pages/Drive/Drive'), [
  'drive', 'filePanel', 'knowledge', 'mcp', 'pageViewer', 'toolArtifact',
]);

// Chunk thunks shared by the lazy components and preloadRouteChunk — import()
// is deduped by the module system, so a preload and the lazy mount share one
// network fetch. Keyed by every section `BASE_SECTIONS` names, and a pack's
// routes bring their own, so a link the chat routes in place always has a page.
const routeChunks = {
  chat: withCopy(() => import('../../pages/ChatAgent/ChatAgent'), [
    'automation', 'filePanel', 'mcp', 'pageViewer', 'plugins', 'settings', 'setup', 'toolArtifact', ...__PACK_COPY_CHAT__,
  ]),
  automations: withCopy(() => import('../../pages/Automations/Automations'), [
    'automation', 'mcp', 'settings', ...__PACK_COPY_AUTOMATIONS__,
  ]),
  // The knowledge base's former addresses, which forward to the Drive.
  knowledge: driveChunk,
  library: driveChunk,
  drive: driveChunk,
  plugins: pluginsChunk,
  settings: withCopy(() => import('../../pages/Settings/Settings'), [
    'filePanel', 'pageViewer', 'settings', 'setup', ...__PACK_COPY_SETTINGS__,
  ]),
  // Alias so preloading /connectors (the legacy path) warms the right chunk.
  connectors: pluginsChunk,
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
const Settings = lazyWithMotion(routeChunks.settings);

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
 * competes with what the page in view is still loading. A section's first
 * visit then renders at once: its keyed Suspense mounts fresh, with nothing of
 * its own to hold, so a chunk still in flight showed the pane's loader. */
function useWarmSections(): void {
  const order = warmOrderFor(useServerPacks());
  useEffect(() => {
    let cancelled = false;
    let cancelWait = () => {};
    const idle = (run: () => void) => {
      cancelWait = whenIdle(run, { timeout: WARM_IDLE_TIMEOUT_MS, fallbackMs: WARM_IDLE_TIMEOUT_MS });
    };
    const warm = (i: number) => {
      if (cancelled || i >= order.length) return;
      void routePreloads[order[i]]().then(() => idle(() => warm(i + 1)));
    };
    idle(() => warm(0));
    return () => {
      cancelled = true;
      cancelWait();
    };
  }, [order]);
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
  const isMobile = useIsMobile();
  useSyncUserLocale();
  usePreferencesSync();
  useWarmSections();
  // A pack the server does not run has no pages here: its addresses go where unknown ones go.
  const offered = useServerPacks();
  // Key by top-level path segment so /chat sub-routes share a key (no re-animation)
  const pageKey = location.pathname.split('/')[1] || OPENING_SECTION;

  // A chunk a deploy deleted rejects rather than stays pending, so Suspense
  // hands the throw straight up; without a boundary it reaches the root and
  // takes the sidebar with it, and the pane's spinner hangs forever.
  //
  // Inside Suspense, not around it, even though both placements catch the
  // rejection (pinned in src/lib/__tests__/staleBuild.test.tsx). The boundary is keyed by
  // route so navigating away from a dead chunk clears the error, and a key on
  // the outside remounts Suspense along with it. Desktop already remounts this
  // subtree through the keyed fade wrapper, but mobile renders it directly, and a
  // freshly mounted Suspense boundary has no previous content to hold — so it
  // must show its fallback, and with the router's transition-wrapped updates
  // every first navigation to a route flashed the pane spinner where it used to
  // switch in place.
  const routes = (
    <Suspense fallback={<PageLoading variant="pane" />}>
      <StaleBuildBoundary key={pageKey} variant="pane">
        <Routes location={location}>
          <Route path="/chat" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId/:taskId" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId" element={<ChatAgent />} />
          <Route path="/chat/:workspaceId" element={<ChatAgent />} />
          <Route path="/automations" element={<Automations />} />
          {/* The knowledge bases are kept in the Drive: neither is reachable without both. */}
          <Route path="/knowledge" element={<FeatureRoute features={KNOWLEDGE_FEATURES}><KnowledgeRedirect /></FeatureRoute>} />
          <Route path="/library" element={<FeatureRoute features={KNOWLEDGE_FEATURES}><KnowledgeRedirect /></FeatureRoute>} />
          <Route path="/drive" element={<FeatureRoute features={['drive']}><Drive /></FeatureRoute>} />
          <Route path="/plugins" element={<Plugins />} />
          <Route path="/connectors" element={<LegacyConnectorsRedirect />} />
          <Route path="/settings" element={<Settings />} />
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

  // On mobile, skip the fade: instant page switches feel snappier. The
  // wrapper is not cosmetic symmetry with the desktop branch below: it carries
  // the same `minHeight: 0`, which is the only thing that lets the route shrink
  // when the banner takes part of the column. Without it a route root pinned
  // with `min-height: 100%` (the dashboard) keeps the full column height and
  // its last banner's-worth of scroll area slides under the bottom tab bar —
  // invisible to an `.app-main` overflow check, because `.app-main` reserves
  // exactly that strip as padding for the tab bar. It must also stay a flex
  // column: the mobile dashboard is `height: auto` and relies on being a flex
  // item for its height, so a plain block wrapper would let it grow to its full
  // scroll height instead.
  if (isMobile) {
    return (
      <div className="main" style={{ height: '100%' }}>
        <NetworkBanner />
        <RulesUnknownBanner />
        <ClaudeCodeAnnouncement />
        <div style={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0 }}>
          {routes}
        </div>
        <ContextOverflowPill />
      </div>
    );
  }

  return (
    <div className="main">
      <NetworkBanner />
      <RulesUnknownBanner />
      <ClaudeCodeAnnouncement />
      {/* Keyed on the section so a new one mounts fresh. It swaps in at once:
          the page under it draws in its final frame, and a fade over that
          only delays it. */}
      <div
        key={pageKey}
        // `minHeight: 0` is what lets flex actually shrink this when the
        // banner takes part of the column. A flex item defaults to
        // `min-height: auto`, so without it a tall route (the dashboard grid)
        // refuses to go below its min-content height and hangs out of the
        // shell instead. It only sizes THIS wrapper though: a route root that
        // pins itself to the viewport instead of its container overflows the
        // shrunken column by exactly the banner's height (see AGENTS.md).
        style={{ height: '100%', minHeight: 0 }}
      >
        {routes}
      </div>
      <ContextOverflowPill />
    </div>
  );
}

export default Main;
