import React, { Suspense, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { I18nProvider } from 'react-aria-components';
import { Routes, Route, Navigate, useNavigate, useLocation } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import AppSidebar from './components/Sidebar/AppSidebar';
import AppTopBar from './components/TopBar/AppTopBar';
import { TopBarSlotContext, useTopBarHost } from './components/TopBar/topBarSlot';
import { useSidebarPeek } from './components/Sidebar/useSidebarPeek';
import { SidebarRevealContext } from './components/Sidebar/sidebarRevealContext';
import { useSidebarShortcut } from './components/Sidebar/sidebarShortcut';
import { PageTabsProvider } from './components/PageTabs/PageTabsProvider';
import { usePageTabsOn } from './components/PageTabs/usePageTabsOn';
import { PortalHostProvider } from './components/AccountPortal/PortalHost';
import { useResumeTab } from './components/PageTabs/useResumeTab';
import { cn } from '@/lib/utils';
import { SIDEBAR_DEFAULT_WIDTH, clampSidebarWidth } from './components/Sidebar/sidebarWidth';
import { useScrollMemory } from './lib/scrollMemory';
import BottomTabBar from './components/BottomTabBar/BottomTabBar';
import Main, { preloadRouteChunk } from './components/Main/Main';
import PageLoading from './components/PageLoading/PageLoading';
import AuthConfirm from './pages/Login/AuthConfirm';
import { usePackPublicRoutes } from './pages/PackPublicPages';
import { useTranslation } from 'react-i18next';
import { useAuth } from './contexts/AuthContext';
import { useIsMobile } from './hooks/useIsMobile';
import { useServerPacks } from './hooks/useServerPacks';
import { useSyncAppearance } from './hooks/useAppearance';
import { useSyncUserLocale } from '@/hooks/useSyncUserLocale';
import { useLocale } from './hooks/useLocale';
import { useShellOnboardingRoute } from './hooks/useOnboardingRoute';
import { setupSkipped } from './hooks/useSetupGate';
import { shellTarget } from './pages/Setup/answers/gate';
import { useFinderSync } from './lib/finder';
import { canAddThisMac, isDesktopShell } from './lib/desktop';
import { ExternalRedirect } from './components/ExternalRedirect';
import { isPlatformMode, APP_ENTRY_PATH } from './config/hostMode';
import { ONBOARDING_USE_URL, PRIVACY_URL } from './config/supportLinks';
import { AUTH_BROADCAST_CHANNEL, type AuthBroadcastMessage } from './lib/oauthPopup';
import { inAppPath } from './lib/inAppPath';
import { clearSetupReturn } from './lib/setupReturn';
import { OnboardingProvider, OnboardingHostGate } from './pages/Onboarding';
import { WELCOME_PATH } from './pages/Onboarding/welcome/paths';
import { WELCOME, welcomeFor } from './pages/Onboarding/registry/welcome';
import { StaleBuildBoundary } from './components/StaleBuildBoundary';
import { ConnectConsentHost } from './pages/Plugins/components/ConnectConsentHost';
import { ConnectLandingHost } from './pages/Plugins/components/ConnectLandingHost';
import { ThreadLifecycleFeed } from './lib/threadLifecycle/ThreadLifecycleFeed';
import { CliApprovalHost } from './components/CliApproval/CliApprovalHost';
import { VendorTermsHost } from './components/VendorTerms/VendorTermsHost';
import { WarmHome } from './components/WarmHome';
import { ThisMacFirstRunGate } from './pages/ThisMac/ThisMacFirstRunGate';
import { HostedSignInGate } from './components/HostedSignInGate';
import { SuspendedGate } from './components/organization/SuspendedAccount';
import { forgetHostedSignIn, hostedSignInReturn, landAfterSignIn } from './lib/hostedSignIn';
import { markBooted, reloadIfStale, watchStaleBuild } from './lib/staleBuild';
import { appSectionOf, openingPathFor } from './lib/appRoutes';
import { publicSharePath } from './lib/sharedLinks';
import { lazyWithMotion } from './lib/lazyWithMotion';
import { CommandPaletteProvider } from './components/CommandPalette/CommandPaletteProvider';
import { CreateWorkspaceHost } from './components/CreateWorkspaceHost';
import { DesktopMenuCommands } from './lib/desktopMenuCommands/DesktopMenuCommands';
import { setSentryUser } from './lib/sentry';
import { ThreadOpenClock } from './lib/ThreadOpenClock';
import { withCopy } from '@/i18n';
import './App.css';

// Login carries the market-tape canvas subsystem (~2k lines that only a
// logged-out visitor ever renders) — split it out of the main bundle.
// Login, reset and the legal pages animate nothing, so they stay on plain
// React.lazy: lazyWithMotion would fetch framer before the logged-out first
// screen could render. One that gains motion moves to lazyWithMotion.
const LoginPage = React.lazy(() => import('./pages/Login/LoginPage'));
// The public share route reuses the chat transcript renderer, so a static import
// pulled the whole ChatAgent tree — plus the markdown and chart vendors it reaches
// — into the entry chunk that every visitor loads before login.
const SharePage = lazyWithMotion(withCopy(() => import('./pages/SharedChat/SharePage'), [...__PACK_COPY_SHARE_PAGE__]));
const SetupWizard = lazyWithMotion(withCopy(() => import('./pages/Setup/SetupWizard'), ['models', 'setup']));
// A pack's welcome flow renders in place of the whole app layout, so it is
// the shell's to load rather than one of Main's routes. Without one,
// `/welcome` is an address no route takes and goes to the opening page.
const Welcome = WELCOME ? lazyWithMotion(WELCOME.load) : null;
const Legal = React.lazy(() => import('./pages/Legal/Legal'));
// The desktop shell's menu bar panel, loaded only in that window.
const DesktopMenubar = React.lazy(withCopy(() => import('./pages/DesktopMenubar/MenubarPage'), [
  'settings', ...__PACK_COPY_MENUBAR__,
]));
const ResetPassword = React.lazy(() => import('./pages/Login/ResetPassword'));

/** How long a callback may sit holding neither a session nor a stated reason
 *  before it is called a failure. What it waits on is the `?code=` exchange the
 *  Supabase client runs on load, which is the same wait AuthConfirm bounds. */
const CALLBACK_TIMEOUT_MS = 8000;

/**
 * The failure a callback arrived carrying, or null for none. Two writers put it
 * in two places: Supabase reports a denied or expired authorization in the query
 * under PKCE and in the hash under implicit, and the desktop shell writes its own
 * prose into the query when it declines a flow it cannot finish (no free loopback
 * port, a timeout, a second sign-in superseding this one) — this route is the
 * only channel it has for saying so. Read during render, not from an effect: the
 * Supabase client strips the URL as soon as it has consumed it.
 */
function callbackFailure(): string | null {
  const query = new URLSearchParams(window.location.search);
  const hash = new URLSearchParams(window.location.hash.slice(1));
  const read = (key: string) => query.get(key) || hash.get(key);
  return read('error_description') || read('error');
}

/**
 * Handles the OAuth redirect from Supabase. Three modes:
 * - Popup (opened by loginWithProvider): broadcast to the opener and close.
 * - Top-level (fallback when the popup was blocked): navigate to /dashboard.
 * - Failed: say why, and offer the way back. Waiting only on a session leaves
 *   every flow that ends without one behind a message promising a sign-in that
 *   is not coming, and no way out of the page but quitting.
 */
function AuthCallback() {
  const { isLoggedIn } = useAuth();
  const navigate = useNavigate();
  const { t: tAuth } = useTranslation();
  // Two failures with different standing. A stated one is somebody's answer --
  // the provider denied it, or the shell could not finish it -- and it holds
  // even if a session from an earlier sign-in is sitting in the cookie jar.
  const [stated] = useState<string | null>(callbackFailure);
  // A timeout is only us giving up on the wait. Nobody said no, so a session
  // that lands on a slow connection after the deadline still wins the page;
  // latching this into `stated` is what used to strand it behind an error.
  const [timedOut, setTimedOut] = useState(false);
  const failure = stated ?? (timedOut ? tAuth('auth.errors.generic') : null);

  // Whether this document is the child window loginWithProvider opened. The
  // failure UI needs it too, so it is read here rather than inside the effect:
  // in a popup there is no back to go to, the page it would go back to is in
  // the opener and still on screen.
  const isPopup = typeof window !== 'undefined' && !!window.opener && window.opener !== window;

  useEffect(() => {
    if (stated) return;
    if (!isLoggedIn) {
      // No session and nobody said why. Whatever dropped the flow is not going
      // to report it later, so bound the wait instead of spinning on it.
      const deadline = setTimeout(() => setTimedOut(true), CALLBACK_TIMEOUT_MS);
      return () => clearTimeout(deadline);
    }

    if (isPopup) {
      try {
        const channel = new BroadcastChannel(AUTH_BROADCAST_CHANNEL);
        const msg: AuthBroadcastMessage = { type: 'oauth-complete' };
        channel.postMessage(msg);
        channel.close();
      } catch {
        // BroadcastChannel unsupported — the opener will pick up the cookie
        // on its next session check (page focus, navigation, etc.).
      }
      window.close();
      return;
    }

    const redirectTo = inAppPath(new URLSearchParams(window.location.search).get('redirect'));
    if (redirectTo) {
      window.location.href = redirectTo;
      return;
    }
    landAfterSignIn(navigate);
  }, [stated, isPopup, isLoggedIn, navigate]);

  if (failure) {
    return (
      // A timeout swaps this in eight seconds after the page settled on
      // "Signing you in", with nothing on screen changing that a screen reader
      // would otherwise report. `alert` is what makes the swap audible, and it
      // carries the button's label with it, so the way out is announced too.
      <div
        role="alert"
        className="flex flex-col items-center justify-center gap-5 min-h-screen px-6 text-center"
        style={{ backgroundColor: 'var(--color-bg-page)' }}
      >
        <p className="text-sm max-w-sm" style={{ color: 'var(--color-text-secondary)' }}>{failure}</p>
        <button
          type="button"
          className="text-sm rounded-md px-3 py-1.5"
          style={{ color: 'var(--color-text-primary)', border: '1px solid var(--color-border-default)' }}
          onClick={() => {
            // Navigating a popup would leave a second login page stranded in a
            // window the user still has to find and close, while the real one
            // waits untouched in the opener. Hand the window back instead --
            // the opener holds no pending state, so it needs no telling.
            if (isPopup) window.close();
            else navigate(APP_ENTRY_PATH, { replace: true });
          }}
        >
          {isPopup ? tAuth('common.close') : tAuth('auth.backToLogin')}
        </button>
      </div>
    );
  }

  return (
    <div className="flex items-center justify-center min-h-screen" style={{ backgroundColor: 'var(--color-bg-page)' }}>
      <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>{tAuth('auth.signingIn')}</p>
    </div>
  );
}

/**
 * The shell's one delivery route, which is why an email token can land on it.
 *
 * `deeplink.toAppUrl` resolves every `langalpha://` URL onto `/callback` and
 * copies only the query across, so a confirmation handed back from the browser
 * arrives here rather than at the page that owns email tokens. Forward it on
 * unread: verifying it in two places would be two ways to consume one
 * single-use token.
 */
function CallbackRoute() {
  const { search } = useLocation();
  const params = new URLSearchParams(search);
  if (params.get('token_hash') && params.get('type')) {
    return <Navigate to={`/auth/confirm${search}`} replace />;
  }
  return <AuthCallback />;
}

/**
 * Redirects to the opening page or a ?redirect= target after login. A desktop window
 * that signed in on the portal comes back here without the query, so the target
 * it left with stands in. Read once: `App` clears that note once signed in.
 * With page tabs on, the page the tab in front was showing takes the
 * opening page's place.
 */
function RootRedirect() {
  const [redirectTo] = useState(() =>
    inAppPath(new URLSearchParams(window.location.search).get('redirect') ?? hostedSignInReturn())
  );
  const resume = useResumeTab();
  const opening = openingPathFor(useServerPacks());
  if (redirectTo) {
    window.location.href = redirectTo;
    return null;
  }
  if (resume === undefined) return null;
  return <Navigate to={resume ?? opening} replace />;
}

/** Leaves the app for an address outside it, without a history entry to come back to. */
/** Legacy shared-host entry path — sends stale /app links to the root entry. */
function LegacyAppPathRedirect() {
  const { search } = useLocation();
  return <Navigate to={{ pathname: '/', search }} replace />;
}

/**
 * Authenticated app shell — sidebar + main content.
 * Redirects to the setup wizard if the user hasn't configured API keys.
 */
// The key predates hiding; it held the icon rail's collapsed state, which a
// hidden sidebar inherits.
const SIDEBAR_HIDDEN_KEY = 'app-sidebar-collapsed';
const SIDEBAR_WIDTH_KEY = 'app-sidebar-width';
/** Route state that only saves the page a fetch (the sidebar's workspace name and status). */
const ROUTE_HINTS = new Set(['workspaceName', 'workspaceStatus']);
/** A thread the URL names finds its workspace again after a load; a new one does not. */
const NAMED_THREAD = /^\/chat\/t\/(?!__default__(?:\/|$))[^/]+/;

function AuthenticatedShell() {
  const isMobile = useIsMobile();
  const location = useLocation();
  // Without the flow's pack on the server, `/welcome` is an address no route takes.
  const welcomeOffered = welcomeFor(useServerPacks()) !== null;
  const onWelcome = location.pathname === WELCOME_PATH && welcomeOffered;
  const hideTabBar = isMobile && location.pathname.startsWith('/chat/t/');
  const onboarding = useShellOnboardingRoute();

  // A new build is taken on a switch between sections, never inside one: chat
  // keeps every thread it has opened mounted, with its unsent message, while
  // its threads are switched, and only leaving the section lets them go. Not
  // on a switch that hands something over in its route state (a message the
  // dashboard sends into chat), which the page it opens takes and clears. And
  // a macrotask later, once the writes in flight have landed: the page being
  // left saves what it still holds as it unmounts (a dashboard edit on its
  // debounce), and by then that write has started. The timer is not cancelled
  // when the page that opens rewrites its own route state: the switch was
  // decided on the state it arrived with.
  const queryClient = useQueryClient();
  const section = appSectionOf(location.pathname);
  // An empty one hands nothing over (a thread opened from Automations), and
  // nor do hints the page that opens reads again after a load.
  const namesThread = NAMED_THREAD.test(location.pathname);
  const handsOver =
    location.state != null &&
    Object.entries(location.state as object).some(
      ([key, v]) => v !== undefined && !ROUTE_HINTS.has(key) && !(key === 'workspaceId' && namesThread),
    );
  const shownSection = useRef(section);
  useEffect(() => {
    if (section === shownSection.current) return;
    const left = shownSection.current;
    shownSection.current = section;
    if (!left || !section || handsOver) return;
    setTimeout(() => reloadIfStale(() => queryClient.isMutating() === 0), 0);
  }, [section, handsOver, queryClient]);

  // Reaching any page outside setup ends a visit another page sent here, so
  // its return can't catch a later setup opened from inside the app.
  useEffect(() => {
    clearSetupReturn();
  }, []);

  // Warm the target route's chunk while /users/me resolves — the gate below
  // otherwise serializes two network legs (profile fetch, then the lazy
  // import only starts on first render of Main). import() is deduped, so
  // this is free when the gate is already settled. Mount-only: later
  // navigations mount their lazy component directly.
  useEffect(() => {
    if (Welcome && window.location.pathname === WELCOME_PATH) void Welcome.preload();
    else preloadRouteChunk(window.location.pathname, queryClient);
  }, [queryClient]);

  const [sidebarHidden, setSidebarHidden] = useState(() => {
    try {
      return localStorage.getItem(SIDEBAR_HIDDEN_KEY) === 'true';
    } catch {
      return false;
    }
  });
  const toggleSidebar = useCallback(() => {
    setSidebarHidden((prev) => {
      const next = !prev;
      try {
        localStorage.setItem(SIDEBAR_HIDDEN_KEY, String(next));
      } catch {
        // localStorage unavailable (private mode) — hiding still works for the session
      }
      return next;
    });
  }, []);

  // Per-route scroll memory for the shared content scroller: leaving a tab and
  // coming back restores where the user was (0 for first visits, so positions
  // never bleed between routes that share this container).
  const mainRef = useRef<HTMLElement>(null);
  useScrollMemory(mainRef, `route:${location.pathname}`);

  const [sidebarWidth, setSidebarWidth] = useState(() => {
    try {
      const stored = Number(localStorage.getItem(SIDEBAR_WIDTH_KEY));
      return Number.isFinite(stored) && stored > 0 ? clampSidebarWidth(stored) : SIDEBAR_DEFAULT_WIDTH;
    } catch {
      return SIDEBAR_DEFAULT_WIDTH;
    }
  });
  // Live drag updates write --sidebar-width straight to the DOM (no re-render
  // per pointermove — the whole route tree lives under this shell); React state
  // and localStorage only sync on commit (drag end / double-click reset).
  const layoutRef = useRef<HTMLDivElement>(null);
  // The one writer of the width, on the root and on the layout. The root's
  // copy reaches what renders outside the layout (see below); the layout's
  // starts out in its JSX, so its first frame already has it.
  const writeSidebarWidth = useCallback((value: string) => {
    document.documentElement.style.setProperty('--sidebar-width', value);
    layoutRef.current?.style.setProperty('--sidebar-width', value);
  }, []);
  const handleSidebarWidthChange = useCallback((width: number, commit = false) => {
    // Written on every call, commit or not: when the committed width equals the
    // current state React bails out of the render, so the effect below never
    // re-runs and the DOM would keep whatever the last pointermove left behind.
    writeSidebarWidth(`${width}px`);
    if (!commit) return;
    setSidebarWidth(width);
    try {
      localStorage.setItem(SIDEBAR_WIDTH_KEY, String(width));
    } catch {
      // localStorage unavailable — width still applies for the session
    }
  }, [writeSidebarWidth]);
  // Published on the document root, not on .app-layout: custom properties only
  // inherit downward, and every fixed overlay that has to dodge the sidebar
  // (the dashboard's floating chat and edit toolbar)
  // is viewport-anchored — some of them portalled clean out of the layout
  // subtree. Off the root they'd read the default from tokens.css and sit under
  // the sidebar. 0 on mobile, where no sidebar renders, and while it is hidden.
  const sidebarWidthVar = isMobile || sidebarHidden ? '0px' : `${sidebarWidth}px`;
  useLayoutEffect(() => {
    writeSidebarWidth(sidebarWidthVar);
    return () => {
      document.documentElement.style.removeProperty('--sidebar-width');
    };
  }, [writeSidebarWidth, sidebarWidthVar]);
  // The bar spans the content column only while it holds something there: the
  // open pages, or a page's own controls (TopBarActions), which live there in
  // place of a page header. Otherwise its corner sits over the sidebar's own
  // top row and the page keeps the window's full height.
  const pageTabsOn = usePageTabsOn();
  const topBar = useTopBarHost();
  const showTopBar = !isMobile && (pageTabsOn || topBar.claimed);
  const { peek, panelRef, cornerRef } = useSidebarPeek(sidebarHidden);
  useSidebarShortcut(isMobile ? undefined : toggleSidebar);
  // Hidden with no bar across the page, the toggle moves into the page's own
  // top row rather than putting a row above it, so the page's header stays put,
  // and the bar's corner comes back only over a peek.
  const toggleInPage = !isMobile && sidebarHidden && !showTopBar;
  const sidebarReveal = useMemo(
    () => (toggleInPage ? { onToggle: toggleSidebar, hover: peek.toggleHover } : null),
    [toggleInPage, toggleSidebar, peek.toggleHover],
  );

  // While the user profile is loading, show the loading state to avoid
  // flashing protected content before the gate check completes.
  if (onboarding.kind === 'loading') {
    return <PageLoading />;
  }

  // The hosted onboarding, the setup step to resume, the two questions
  // or the provider setup come before any page of the app, /welcome and the
  // first chat included.
  const target = shellTarget(onboarding, { desktop: isDesktopShell(), skipped: setupSkipped(), canPair: canAddThisMac() });
  if (target?.kind === 'platform' && ONBOARDING_USE_URL) {
    return <ExternalRedirect to={ONBOARDING_USE_URL} />;
  }
  if (target?.kind === 'path') {
    return <Navigate to={target.to} replace />;
  }

  // The desktop app's first run on a Mac asks where the agents work before
  // anything warms Home, which would build a cloud computer.
  return (
    <ThisMacFirstRunGate>
    <OnboardingProvider>
      <ThreadLifecycleFeed />
      {/* One prompt at a time: the agent's command requests first, then vendor terms. */}
      <CliApprovalHost fallback={(held) => <VendorTermsHost held={held} />} />
      <WarmHome />
      {onWelcome && Welcome ? (
        // Full screen and none of the app's chrome: the flow is the page.
        // The hosts below stay, since a brokerage connect it starts asks for
        // consent and comes back through them.
        <Suspense fallback={<PageLoading />}>
          <StaleBuildBoundary>
            <Welcome />
          </StaleBuildBoundary>
        </Suspense>
      ) : (
        <CreateWorkspaceHost>
          <PageTabsProvider>
          <PortalHostProvider>
          <CommandPaletteProvider>
            {/* The width again on the layout itself, so the sidebar, the top bar
                and the column have it on their first frame: the root's copy can
                land a commit later, and they would ease in from zero. */}
            <div
              ref={layoutRef}
              className={cn('app-layout', showTopBar && 'app-layout--topbar', !isMobile && sidebarHidden && 'app-layout--sidebar-hidden')}
              style={{ '--sidebar-width': sidebarWidthVar } as React.CSSProperties}
            >
              {!isMobile && (
                <>
                  <AppSidebar
                    hidden={sidebarHidden}
                    width={sidebarWidth}
                    onWidthChange={handleSidebarWidthChange}
                    peek={peek}
                    panelRef={panelRef}
                  />
                  {(!toggleInPage || peek.open) && <AppTopBar
                    sidebarHidden={sidebarHidden}
                    onToggleSidebar={toggleSidebar}
                    peek={peek}
                    cornerRef={cornerRef}
                    spans={showTopBar}
                    slotRef={topBar.slotRef}
                  />}
                </>
              )}
              {isMobile && !hideTabBar && <BottomTabBar />}
              <main ref={mainRef} className={`app-main${hideTabBar ? ' app-main--no-tab' : ''}`}>
                <TopBarSlotContext.Provider value={topBar.context}>
                  <SidebarRevealContext.Provider value={sidebarReveal}>
                    <Main />
                  </SidebarRevealContext.Provider>
                </TopBarSlotContext.Provider>
              </main>
            </div>
            <OnboardingHostGate />
            <DesktopMenuCommands onToggleSidebar={isMobile ? undefined : toggleSidebar} />
          </CommandPaletteProvider>
          </PortalHostProvider>
          </PageTabsProvider>
        </CreateWorkspaceHost>
      )}
      <ConnectConsentHost />
      <ConnectLandingHost />
    </OnboardingProvider>
    </ThisMacFirstRunGate>
  );
}

/** The app's language for every react-aria control (month and weekday names,
 *  typeahead order, the controls' own labels) rather than the browser's. A
 *  component of its own, so a language switch re-renders only what reads it. */
function AriaLocale({ children }: { children: React.ReactNode }) {
  const locale = useLocale();
  return <I18nProvider locale={locale}>{children}</I18nProvider>;
}

/** The account's language and look, applied on every signed-in page: the setup wizard and
 *  the welcome flow render outside Main, and a fresh browser has to show the
 *  account's there too. Mounted only while signed in, so a sign-out ends
 *  it and the next account's sign-in starts it afresh. */
function AccountSync() {
  useSyncUserLocale();
  useSyncAppearance();
  return null;
}

/** Where an app address goes signed out: the entry, but a shared link opened
 *  in the app still has a public page, so its address passed on still opens.
 *  Someone who was signed in here (`left`) goes to the entry from there too. */
function SignedOutRedirect({ left }: { left: boolean }) {
  const shared = publicSharePath(useLocation());
  return <Navigate to={(!left && shared) || APP_ENTRY_PATH} replace />;
}

function App() {
  const { isLoggedIn, isInitialized, userId } = useAuth();
  const [wasLoggedIn, setWasLoggedIn] = useState(isLoggedIn);
  if (isLoggedIn && !wasLoggedIn) setWasLoggedIn(true);
  useFinderSync(isInitialized, isLoggedIn ? userId : null);
  const packPublicRoutes = usePackPublicRoutes();

  useEffect(() => setSentryUser(isLoggedIn ? userId : null), [isLoggedIn, userId]);

  // App, not AuthenticatedShell: this has to cover the logged-out routes too,
  // and a stale /login chunk is just as fatal as a stale /dashboard one. Mount
  // here means React rendered, so index.html must stop auto-reloading and start
  // publishing instead — a reload from this point on would discard an agent turn
  // or a half-written message.
  useEffect(() => {
    markBooted();
    return watchStaleBuild();
  }, []);

  // Once initialized, so `RootRedirect` has read the page the trip was for: a
  // session can land while the page is still loading.
  useEffect(() => {
    if (isInitialized && isLoggedIn) forgetHostedSignIn();
  }, [isInitialized, isLoggedIn]);

  if (!isInitialized) {
    return <PageLoading />;
  }

  const appEntryElement = isLoggedIn ? (
    <RootRedirect />
  ) : (
    <HostedSignInGate>
      <Suspense fallback={<PageLoading />}>
        <LoginPage />
      </Suspense>
    </HostedSignInGate>
  );

  return (
    <AriaLocale>
    <ThreadOpenClock signedOut={!isLoggedIn} />
    {isLoggedIn && <AccountSync />}
    <Routes>
      <Route path={APP_ENTRY_PATH} element={appEntryElement} />
      {isPlatformMode && APP_ENTRY_PATH === '/' && (
        <Route path="/app" element={<LegacyAppPathRedirect />} />
      )}
      <Route path="/callback" element={<CallbackRoute />} />
      {/* Supabase email-link landing (signup confirm, magic link, recovery).
          Static import so verification starts without a chunk-fetch flash.
          The trailing segment names the desktop edition a link came from, since
          `withShellReturn` marks the path: the email template appends its own
          `?`, leaving no room for a query marker. Taken as a parameter rather
          than one route per edition, because `desktopAuthHandoff` is what
          decides which segments mean anything — an unknown one just confirms
          here, like the bare path. */}
      <Route path="/auth/confirm" element={<AuthConfirm />} />
      <Route path="/auth/confirm/:shell" element={<AuthConfirm />} />
      <Route path="/reset-password" element={
        <Suspense fallback={<PageLoading />}>
          <ResetPassword />
        </Suspense>
      } />
      <Route path="/reset-password/:shell" element={
        <Suspense fallback={<PageLoading />}>
          <ResetPassword />
        </Suspense>
      } />
      {/* Chats share under /s/, files and apps live under /a/. The codes are
          one namespace, so either prefix opens any of them. */}
      <Route path="/s/:shareToken" element={
        <Suspense fallback={<PageLoading />}>
          <SharePage />
        </Suspense>
      } />
      <Route path="/a/:shareToken" element={
        <Suspense fallback={<PageLoading />}>
          <SharePage />
        </Suspense>
      } />
      {/* The policy is published at its own address; links made to this path
          still reach it. */}
      {PRIVACY_URL && <Route path="/privacy" element={<ExternalRedirect to={PRIVACY_URL} />} />}
      <Route path="/legal" element={
        <Suspense fallback={<PageLoading />}>
          <Legal />
        </Suspense>
      } />
      <Route path="/setup/*" element={
        isLoggedIn ? (
          <SuspendedGate>
            <Suspense fallback={<PageLoading />}>
              <SetupWizard />
            </Suspense>
          </SuspendedGate>
        ) : (
          <Navigate to={APP_ENTRY_PATH} replace />
        )
      } />
      {/* The desktop shell's menu bar window. None of the app shell, and its
          own signed-out state rather than the entry's: a sign-in started
          here would take over a panel too small to hold it. */}
      <Route path="/desktop/menubar" element={
        <Suspense fallback={null}>
          <DesktopMenubar />
        </Suspense>
      } />
      {/* The pages packs serve signed in or out (`ShellPart.publicPages`). */}
      {packPublicRoutes}
      <Route path="/*" element={
        isLoggedIn ? <SuspendedGate><AuthenticatedShell /></SuspendedGate> : <SignedOutRedirect left={wasLoggedIn} />
      } />
    </Routes>
    </AriaLocale>
  );
}

export default App;
