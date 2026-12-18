import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from 'react';
import { useLocation, useNavigate } from 'react-router';
import { useUser } from '@/hooks/useUser';
import { useWorkspaces } from '@/hooks/useWorkspaces';
import { useOnboardingProgress } from '@/hooks/useOnboardingProgress';
import { useOnboardingRoute } from '@/hooks/useOnboardingRoute';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useThreadKind } from '@/pages/ChatAgent/hooks/useThreadKind';
import { INTEGRATIONS_URL } from '@/config/supportLinks';
import { isDesktopShell } from '@/lib/desktop';
import { openAfterStamp } from './consoleHandOff';
import {
  isPersonalizationSnoozed,
  subscribePersonalizationSnooze,
} from './personalizationBanner';
import { useOnboardingPrefs } from './useOnboardingPrefs';
import { useFirstTurnThread } from './useFirstTurnThread';
import { useThisMacTask } from './useThisMacTask';
import { openingPathFor } from '@/lib/appRoutes';
import { useServerPacks } from '@/hooks/useServerPacks';
import { WELCOME_PATH, isLegacyOnboardingSearch, legacyOnboardingTarget } from './welcome/paths';
import { welcomeFor } from './registry/welcome';
import { readMirror, type OnboardingMirror } from './mirror';
import { ANNOUNCEMENTS, announcementsFor, deployedIntrosFor, deployedTasksFor, tasksFor } from './registry';
import { unseenReleases, latestReleaseVersion } from './engine/whatsNew';
import {
  useOnboardingOrchestrator,
  type OnboardingPhase,
} from './engine/useOnboardingOrchestrator';
import type { AnnouncementDef, DoneSignal, GettingStartedTaskDef, PageIntroDef } from './registry';

export interface GettingStartedTaskState {
  def: GettingStartedTaskDef;
  done: boolean;
}

interface GettingStartedState {
  visible: boolean;
  tasks: GettingStartedTaskState[];
  doneCount: number;
  dismiss: () => void;
  /** Stamp a task done (external tasks complete on click — no route to
   *  observe). Resolves once the stamp has landed or failed; never rejects. */
  completeTask: (id: string) => Promise<void>;
}

interface OnboardingContextValue {
  phase: OnboardingPhase;
  unseen: AnnouncementDef[];
  // page intros
  activeIntro: PageIntroDef | null;
  dismissPageIntro: () => void;
  /** The open intro could not show: closes it unseen, for this session only. */
  abandonPageIntro: () => void;
  // getting-started checklist
  gettingStarted: GettingStartedState;
  // What's-New
  acknowledgeWhatsNew: () => void;
  // settings affordances — return false when the persist write was refused
  // (cold cache), so Settings can skip a "done" toast it can't honor.
  replayGuides: () => boolean;
  resetOnboarding: () => boolean;
  /** The user passed on the welcome flow: it never opens by itself again. */
  skipWelcome: () => void;
  /** The chat apps prompt under a finished reply, in one thread. */
  chatAppsPrompt: ChatAppsPrompt;
}

export interface ChatAppsPrompt {
  /** Hosted only, for an account whose setup ran the answers flow, until the
   *  user said Not now or opened the chat apps page. Whether a chat app is
   *  linked is the card's to read. */
  offered: boolean;
  /** The one thread it shows in, once it has shown; null before. */
  threadId: string | null;
  /** Records the thread it first showed in. */
  pin: (threadId: string) => void;
  dismiss: () => void;
  /** Opens the chat apps page, which completes that task. */
  connect: () => void;
}

const OnboardingContext = createContext<OnboardingContextValue | null>(null);

// eslint-disable-next-line react-refresh/only-export-components
export function useOnboarding(): OnboardingContextValue {
  const ctx = useContext(OnboardingContext);
  if (!ctx) throw new Error('useOnboarding must be used within <OnboardingProvider>');
  return ctx;
}

/** The chat apps prompt, or null outside the provider (a page rendered on
 *  its own), which offers none. */
// eslint-disable-next-line react-refresh/only-export-components
export function useChatAppsPrompt(): ChatAppsPrompt | null {
  return useContext(OnboardingContext)?.chatAppsPrompt ?? null;
}

export function OnboardingProvider({ children }: { children: ReactNode }) {
  const { pathname, search, state } = useLocation();
  const navigate = useNavigate();
  const { user } = useUser();
  const {
    prefs,
    isLoading: prefsLoading,
    isLoaded: prefsLoaded,
    markPageIntroSeen,
    markTaskDone,
    dismissGettingStarted,
    replayGuides: replayGuidesPrefs,
    setLastSeenReleaseVersion,
    ensureFirstRun,
    markWelcomeSkipped,
    dismissChatAppsPrompt,
    pinChatAppsPrompt,
    resetAll,
  } = useOnboardingPrefs();
  // The shell renders on the onboarding route this browser remembers while the
  // live one is read (useShellOnboardingRoute), and a remembered "done" can be
  // stale: an account reset elsewhere. Nothing here may record a first run or
  // open the welcome flow on it, so the provider waits for the live read as it
  // waits for its prefs.
  const routeLoading = useOnboardingRoute().kind === 'loading';
  const isLoading = prefsLoading || routeLoading;
  const isLoaded = prefsLoaded && !routeLoading;
  // What a pack the server does not run would offer (its flow, intros, tasks
  // and news) is left out, as in a build without it.
  const offered = useServerPacks();
  const welcomeFlow = welcomeFor(offered);
  const announcements = announcementsFor(offered);
  const deployedIntros = deployedIntrosFor(offered);
  const deployedTasks = deployedTasksFor(offered);
  const allTasks = tasksFor(offered);
  const opening = openingPathFor(offered);

  // Synchronous, read once the user resolves: anti-flash suppression source
  // for page intros. The mirror is keyed per user, so the read waits for the
  // user id; until then intros stay suppressed (mirror "not ready"), which
  // preserves the suppress-only invariant. Lazy init — useRef(readMirror())
  // would re-read+parse localStorage on every render of this shell-wrapping
  // provider (it re-renders per route change).
  const userId = user?.user_id ?? null;
  const mirrorRef = useRef<OnboardingMirror | null | undefined>(undefined);
  if (mirrorRef.current === undefined && userId) mirrorRef.current = readMirror(userId);

  // Intros opened this session. Authoritative the instant one closes, unlike
  // the async prefs write + mount-time mirror — prevents the orchestrator from
  // re-opening an intro the moment it's dismissed (loop).
  const shownIntrosRef = useRef(new Set<string>());

  const [phase, setPhase] = useState<OnboardingPhase>('idle');
  const [activeIntroId, setActiveIntroId] = useState<string | null>(null);

  const unseen = useMemo(() => unseenReleases(prefs, announcements), [prefs, announcements]);

  // Stamp first-run once prefs resolve, so brand-new users start "caught up"
  // (page intros, not a What's-New backlog). It waits for the account too.
  // After an in-place account switch the next account's prefs can land before
  // its user row does, since the sign-in sync seeds them, and a stamp sent in
  // that gap would land before `firstRun` below could read the first visit.
  const firstRunStampedRef = useRef(false);
  useEffect(() => {
    if (isLoading || !userId || firstRunStampedRef.current) return;
    if (prefs.firstRunAt === null) {
      firstRunStampedRef.current = true;
      // Re-arm on a refused or failed write so the stamp isn't lost for the
      // whole session — the next prefs/route change retries it.
      const accepted = ensureFirstRun(latestReleaseVersion(ANNOUNCEMENTS), {
        onError: () => {
          firstRunStampedRef.current = false;
        },
      });
      if (!accepted) firstRunStampedRef.current = false;
    }
  }, [isLoading, userId, prefs.firstRunAt, ensureFirstRun]);

  // Whether the engine had never run for this account when its prefs first
  // loaded this session, which is what makes this visit the account's first.
  // Captured before the stamp above lands, and kept for the session. It is
  // held with the account it was read for. Signing in to another account
  // without signing out clears the cache in place (AuthContext) and leaves
  // this provider mounted, so the last account's answer must not stand for
  // the next one: that one is read again once its own prefs have loaded.
  const [firstRunRead, setFirstRunRead] = useState<{ userId: string; firstRun: boolean } | null>(null);
  if (userId && !isLoading && firstRunRead?.userId !== userId) {
    setFirstRunRead({ userId, firstRun: prefs.firstRunAt === null });
  }
  const firstRun = firstRunRead?.userId === userId ? firstRunRead.firstRun : null;

  // A new account's first visit opens the welcome flow, once, where the pack
  // that adds it says. Any visit to the flow this session counts as that once,
  // so leaving it before the user row catches up cannot reopen it.
  // The guard holds the account it was set for, for the same in-place switch
  // as `firstRun`: another account signing in gets a first visit of its own.
  const welcomeOpenedForRef = useRef<string | null>(null);
  useEffect(() => {
    // Nothing is recorded without an account. The user is a dependency, so
    // a visit made while it loads is recorded once it arrives.
    if (!user) return;
    if (pathname === WELCOME_PATH) {
      welcomeOpenedForRef.current = user.user_id;
      return;
    }
    if (!welcomeFlow || welcomeOpenedForRef.current === user.user_id || firstRun === null) return;
    const open = welcomeFlow.autoOpen({
      pathname,
      firstRun,
      onboardingCompleted: user.onboarding_completed === true,
      welcomeSkippedAt: prefs.welcomeSkippedAt,
      createdAt: user.created_at,
      now: Date.now(),
    });
    if (!open) return;
    welcomeOpenedForRef.current = user.user_id;
    navigate(WELCOME_PATH, { replace: true });
  }, [welcomeFlow, pathname, firstRun, user, prefs.welcomeSkippedAt, navigate]);

  // The brokerage sheet the welcome flow replaced opened on
  // `?onboarding=connect`; a link or a sign-in from an older build still lands
  // there. Without the flow it goes to the opening page.
  useEffect(() => {
    if (!isLegacyOnboardingSearch(search)) return;
    navigate(welcomeFlow ? legacyOnboardingTarget(search) : opening, { replace: true });
  }, [welcomeFlow, opening, search, navigate]);

  // First intro for the current route that nothing (server, mirror, session)
  // has recorded as seen. The mirror only suppresses — never triggers.
  // Computed per render, NOT memoized: it reads two refs (mirror, session
  // guard) that a dismissal mutates without changing pathname/prefs — a memo
  // would serve the stale pre-dismiss intro and re-open it.
  // Page intros are a desktop surface: the visual half is hidden on small
  // screens (copy would read as captions for invisible mockups), matching the
  // desktop-only getting-started list. Suppressed — never marked seen — so a
  // later desktop session still offers them.
  const isMobile = useIsMobile();
  // A thread's own intro waits until the route's thread is known not to be a
  // group chat.
  const routeThreadId = /^\/chat\/t\/([^/]+)/.exec(pathname)?.[1] ?? null;
  const routeThreadKind = useThreadKind(routeThreadId ? decodeURIComponent(routeThreadId) : null).kind;
  const mirror = mirrorRef.current ?? null;
  const mirrorReady = mirrorRef.current !== undefined;
  const eligibleIntro = mirrorReady && !isMobile
    ? (deployedIntros.find(
        (intro) =>
          intro.matchRoute(pathname) &&
          (!intro.regularThreadOnly || routeThreadKind === 'thread') &&
          prefs.pageIntrosSeen[intro.id] == null &&
          mirror?.pageIntrosSeen?.[intro.id] == null &&
          !shownIntrosRef.current.has(intro.id)
      ) ?? null)
    : null;

  const activeIntro = useMemo(
    () => deployedIntros.find((intro) => intro.id === activeIntroId) ?? null,
    [deployedIntros, activeIntroId]
  );

  const dismissPageIntro = useCallback(() => {
    if (activeIntroId !== null) {
      shownIntrosRef.current.add(activeIntroId);
      markPageIntroSeen(activeIntroId);
    }
    setActiveIntroId(null);
    setPhase('idle');
  }, [activeIntroId, markPageIntroSeen]);

  // The intro could not show (its copy did not load, as when a deploy retired
  // the chunk). Close WITHOUT marking seen, and hold it off for the session so
  // the orchestrator does not reopen it in a loop; the reload the stale-build
  // notice offers brings it back.
  const abandonPageIntro = useCallback(() => {
    if (activeIntroId !== null) shownIntrosRef.current.add(activeIntroId);
    setActiveIntroId(null);
    setPhase('idle');
  }, [activeIntroId]);

  const acknowledgeWhatsNew = useCallback(() => {
    const latest = latestReleaseVersion(announcements);
    if (latest) setLastSeenReleaseVersion(latest);
    setPhase('idle');
  }, [announcements, setLastSeenReleaseVersion]);

  // An intro must not outlive its page: browser back/forward or a programmatic
  // redirect can change the route under an open intro. Close WITHOUT marking
  // seen — the user didn't finish it, so it re-offers on its own page.
  useEffect(() => {
    if (phase === 'pageIntro' && activeIntro && !activeIntro.matchRoute(pathname)) {
      setActiveIntroId(null);
      setPhase('idle');
    }
  }, [phase, activeIntro, pathname]);

  // Cross-tab acknowledge: another tab stamping What's-New empties `unseen`
  // while this tab's modal is open. The modal renders null on an empty list
  // and only acknowledging leaves the phase — reset to idle so this tab isn't
  // stuck popup-less (which would block every intro for the session).
  useEffect(() => {
    if (phase === 'whatsNew' && unseen.length === 0) setPhase('idle');
  }, [phase, unseen.length]);

  /** Re-show every page tip + the getting-started list (Settings affordance). */
  const replayGuides = useCallback((): boolean => {
    // Persist first: a refused write (cold cache) makes this a no-op rather
    // than clearing local state for a change the server never recorded — the
    // caller then skips the toast and the user can retry once prefs settle.
    if (!replayGuidesPrefs()) return false;
    // Eligibility checks the mount-time mirror snapshot and the session guard
    // before prefs, so without clearing both the replay would silently
    // suppress the very tips it just cleared until reload.
    shownIntrosRef.current.clear();
    mirrorRef.current = null;
    setActiveIntroId(null);
    setPhase('idle');
    return true;
  }, [replayGuidesPrefs]);

  const resetOnboarding = useCallback((): boolean => {
    if (!resetAll()) return false;
    shownIntrosRef.current.clear();
    mirrorRef.current = null;
    // Re-arm the first-run stamp so a reset behaves like a fresh user in this
    // session (caught-up What's-New stamp re-applies once the reset settles).
    firstRunStampedRef.current = false;
    setActiveIntroId(null);
    setPhase('idle');
    return true;
  }, [resetAll]);

  // A new chat's first turn, which no intro pops over, and the welcome flow's
  // conversation, which the getting-started list stays out of too.
  const { firstTurn, welcome: inWelcomeChat } = useFirstTurnThread(pathname, state);

  // Reactive snooze: snoozing the welcome banner fires an event; without it
  // the provider wouldn't re-render and the intro of the page holding the
  // banner would stay suppressed until some unrelated navigation.
  const personalizationSnoozed = useSyncExternalStore(
    subscribePersonalizationSnooze,
    isPersonalizationSnoozed
  );

  // Suppress while onboarding owns the screen: the welcome flow, a new chat's
  // first turn (the welcome flow's among them), and a page while its banner
  // offers the flow (unless snoozed). Read off `onboarding_completed` alone, as
  // the banner is: `personalization_completed` means the user has a key of
  // their own.
  const onboardingCompleted = user?.onboarding_completed === true;
  const suppress =
    firstTurn ||
    pathname === WELCOME_PATH ||
    isLegacyOnboardingSearch(search) ||
    (!onboardingCompleted && welcomeFlow !== null && welcomeFlow.holdsBanner(pathname) && !personalizationSnoozed);

  // Getting-started: auto-complete route-visit tasks. markTaskDone owns the
  // once-per-task guard, so a refused write is not re-sent on the prefs
  // identities its rollback and refetch produce.
  useEffect(() => {
    if (isLoading) return;
    for (const task of deployedTasks) {
      if (!task.visitRoute?.(pathname, search)) continue;
      if (prefs.gettingStartedDoneAt[task.id] != null) continue;
      markTaskDone(task.id);
    }
  }, [deployedTasks, isLoading, pathname, search, prefs, markTaskDone]);

  // Derived signals. The workspace probe is its own lightweight query (limit:1
  // keys its own cache entry, distinct from the gallery's limit:20), and it and
  // this Mac's reads run only while their task is still open: once true, a
  // signal is stamped, so later sessions skip the lookup.
  const listShown = !isLoading && prefs.gettingStartedDismissedAt === null;
  const stamped = (id: string) => prefs.gettingStartedDoneAt[id] != null;
  const { data: workspacesData } = useWorkspaces({
    limit: 1,
    enabled: listShown && !stamped('createWorkspace'),
  });
  const thisMac = useThisMacTask(listShown && !stamped('remoteControl'));
  const signals: Record<DoneSignal, boolean> = {
    hasWorkspace: (workspacesData?.workspaces?.length ?? 0) > 0,
    onboardingCompleted,
    thisMacAdded: thisMac.added,
    inDesktopApp: !isLoading && isDesktopShell(),
  };
  useEffect(() => {
    // Every task, not only this app's: the desktop app stamps the task to get
    // it, which only a browser's list shows.
    for (const task of allTasks) {
      // A saved profile is read live from the user row, so a reset un-checks it.
      if (!task.doneWhen || task.doneWhen === 'onboardingCompleted' || !signals[task.doneWhen]) continue;
      if (prefs.gettingStartedDoneAt[task.id] == null) markTaskDone(task.id);
    }
  }, [allTasks, signals, prefs, markTaskDone]);

  const gettingStarted = useMemo<GettingStartedState>(() => {
    // This Mac's task shows where this Mac can be a computer, and stays once done.
    const shown = deployedTasks.filter((def) => def.offeredOn !== 'thisMac' || thisMac.offered || stamped(def.id));
    const tasks = shown.map((def) => ({
      def,
      done:
        def.doneWhen === 'onboardingCompleted'
          ? onboardingCompleted
          : stamped(def.id) || (!!def.doneWhen && signals[def.doneWhen]),
    }));
    const doneCount = tasks.filter((t) => t.done).length;
    return {
      // Out of the welcome flow's conversation: the user is answering the
      // agent there, and the list comes back on the next page.
      visible:
        !isLoading &&
        !inWelcomeChat &&
        prefs.gettingStartedDismissedAt === null &&
        doneCount < tasks.length,
      tasks,
      doneCount,
      dismiss: dismissGettingStarted,
      completeTask: markTaskDone,
    };
  }, [deployedTasks, prefs, onboardingCompleted, signals, thisMac.offered, isLoading, inWelcomeChat, dismissGettingStarted, markTaskDone]);

  const { progress } = useOnboardingProgress({ enabled: !!INTEGRATIONS_URL });
  const setupRan = !!progress?.setup_completed_at;
  const chatAppsPrompt = useMemo<ChatAppsPrompt>(() => ({
    offered:
      !!INTEGRATIONS_URL &&
      isLoaded &&
      setupRan &&
      prefs.chatAppsPromptDismissedAt === null &&
      prefs.gettingStartedDoneAt.integrations == null,
    threadId: prefs.chatAppsPromptThreadId,
    pin: pinChatAppsPrompt,
    dismiss: dismissChatAppsPrompt,
    connect: () => {
      if (!INTEGRATIONS_URL) return;
      openAfterStamp(markTaskDone('integrations'), INTEGRATIONS_URL);
    },
  }), [isLoaded, setupRan, prefs, dismissChatAppsPrompt, pinChatAppsPrompt, markTaskDone]);

  useOnboardingOrchestrator({
    isLoading,
    phase,
    pathname,
    eligibleIntroId: eligibleIntro?.id ?? null,
    hasUnseenWhatsNew: unseen.length > 0,
    suppress,
    showPageIntro: () => {
      if (eligibleIntro) {
        setActiveIntroId(eligibleIntro.id);
        setPhase('pageIntro');
      }
    },
    showWhatsNew: () => setPhase('whatsNew'),
  });

  const value = useMemo<OnboardingContextValue>(
    () => ({
      phase,
      unseen,
      activeIntro,
      dismissPageIntro,
      abandonPageIntro,
      gettingStarted,
      acknowledgeWhatsNew,
      replayGuides,
      resetOnboarding,
      skipWelcome: markWelcomeSkipped,
      chatAppsPrompt,
    }),
    [
      phase,
      unseen,
      activeIntro,
      dismissPageIntro,
      abandonPageIntro,
      gettingStarted,
      acknowledgeWhatsNew,
      replayGuides,
      resetOnboarding,
      markWelcomeSkipped,
      chatAppsPrompt,
    ]
  );

  return <OnboardingContext value={value}>{children}</OnboardingContext>;
}
