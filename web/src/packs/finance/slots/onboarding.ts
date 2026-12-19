import { withCopy } from '@/i18n';
import type { OnboardingPart, PackIntro, PackIntroStep, PackTask, PackWelcome } from '@/packs/slots/onboarding';
import type { AnnouncementDef, PageIntroStepDef } from '@/pages/Onboarding/registry/types';
import { WELCOME_PATH } from '@/pages/Onboarding/welcome/paths';
import type { FinanceIntroVisualId } from '../introScenes/visuals';
import { shouldAutoOpenWelcome } from '../welcome/autoOpen';

type FinanceStep = PageIntroStepDef & { visual: FinanceIntroVisualId };
type FinanceSteps = [FinanceStep & { platformOnly?: false }, ...FinanceStep[]];

/**
 * The investing profile, brokerages and holdings conversation a new account
 * meets first. It opens by itself only over the dashboard, where signing in
 * and finishing setup both land, and the dashboard offers it in a banner
 * until it is done.
 */
const FINANCE_WELCOME: PackWelcome = {
  // The flow renders in place of the whole app layout, so it is the shell's
  // to load rather than one of Main's routes.
  load: withCopy(() => import('../welcome/Welcome'), ['chatView', 'computers', 'filePanel', 'mcp', 'models', 'org', 'plugins', 'settings', 'welcome', 'workspaces']),
  autoOpen: shouldAutoOpenWelcome,
  holdsBanner: (pathname) => pathname === '/dashboard',
};

const FINANCE_INTROS: readonly PackIntro[] = [
  {
    id: 'dashboard',
    matchRoute: (p) => p === '/dashboard',
    steps: [
      { id: 'overview', visual: 'dashboardGrid' },
      { id: 'customize', visual: 'dashboardCustomize' },
      { id: 'attach', visual: 'dashboardAttach' },
    ] satisfies FinanceSteps,
    place: { after: 'thread' },
  },
  {
    id: 'market',
    matchRoute: (p) => p === '/market',
    steps: [
      { id: 'ask', visual: 'marketAsk' },
      { id: 'draw', visual: 'marketDraw' },
    ] satisfies FinanceSteps,
    place: { after: 'dashboard' },
  },
];

const FINANCE_INTRO_STEPS: readonly PackIntroStep[] = [
  {
    intro: 'thread',
    place: { after: 'filePanel' },
    step: { id: 'chart', visual: 'chartPanel' } satisfies FinanceStep,
  },
];

/** The pages to tour come first on the list, then the investing profile. */
const FINANCE_TASKS: readonly PackTask[] = [
  {
    id: 'dashboard',
    titleKey: 'onboarding.gettingStarted.tasks.dashboard.title',
    descKey: 'onboarding.gettingStarted.tasks.dashboard.desc',
    to: '/dashboard',
    visitRoute: (p) => p === '/dashboard',
    place: 'start',
  },
  {
    id: 'market',
    titleKey: 'onboarding.gettingStarted.tasks.market.title',
    descKey: 'onboarding.gettingStarted.tasks.market.desc',
    to: '/market',
    visitRoute: (p) => p === '/market',
    place: { after: 'dashboard' },
  },
  {
    id: 'profile',
    titleKey: 'onboarding.gettingStarted.tasks.profile.title',
    descKey: 'onboarding.gettingStarted.tasks.profile.desc',
    to: WELCOME_PATH,
    doneWhen: 'onboardingCompleted',
    place: { after: 'market' },
  },
];

const FINANCE_ANNOUNCEMENTS: readonly AnnouncementDef[] = [
  {
    key: 'dashboard-custom-mode',
    // Custom widget layout (#167) + widget framework (#172), released v2026.04.26.
    releaseVersion: '2026.04.26',
    modalTitleKey: 'onboarding.announce.dashCustom.modalTitle',
    modalBodyKey: 'onboarding.announce.dashCustom.modalBody',
  },
];

const onboarding: OnboardingPart = {
  welcome: FINANCE_WELCOME,
  intros: FINANCE_INTROS,
  introSteps: FINANCE_INTRO_STEPS,
  tasks: FINANCE_TASKS,
  announcements: FINANCE_ANNOUNCEMENTS,
};

export default onboarding;
