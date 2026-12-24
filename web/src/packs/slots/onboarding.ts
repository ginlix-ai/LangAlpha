import type {
  AnnouncementDef,
  AutoOpenInput,
  GettingStartedTaskDef,
  PageIntroDef,
  PageIntroStepDef,
} from '@/pages/Onboarding/registry/types';
import type { Anchor } from '../types';
import type { RouteLoad } from './shell';

/**
 * A first-run flow drawn full screen at `WELCOME_PATH` in place of the app's
 * chrome. The shell decides when it opens without loading it, so the two
 * decisions are small functions beside the loader.
 */
export interface PackWelcome {
  /** The flow's page, written as `withCopy(() => import('...'), [...])` like a route's. */
  load: RouteLoad;
  /** Whether this visit opens the flow by itself, unasked. */
  autoOpen: (input: AutoOpenInput) => boolean;
  /**
   * Whether the page at this path offers the flow in a banner until the user
   * takes it up, which holds the page's intro back while it does.
   */
  holdsBanner: (pathname: string) => boolean;
}

export interface PackIntro extends PageIntroDef {
  /** Among the intros, next to one by its id; the first unseen match on a route wins. */
  place: Anchor;
}

export interface PackIntroStep {
  /** The intro it joins, base's or an earlier pack's. */
  intro: string;
  /** Among that intro's steps, next to one by its id. */
  place: Anchor;
  step: PageIntroStepDef;
}

export interface PackTask extends GettingStartedTaskDef {
  /** On the getting-started list, next to a task by its id. */
  place: Anchor;
}

/**
 * What a pack adds to onboarding, from `src/packs/<name>/slots/onboarding.ts`.
 * Read at first load by the onboarding provider and the setup flow, and apart
 * from `shell` so the modules that read it stay free of the shell's hooks.
 */
export interface OnboardingPart {
  /** At most one selected pack may add one. */
  welcome?: PackWelcome;
  intros?: readonly PackIntro[];
  /** Steps added to an intro base or another pack holds. */
  introSteps?: readonly PackIntroStep[];
  tasks?: readonly PackTask[];
  /** Listed after base's; unseen-ness goes by `releaseVersion`, not by order. */
  announcements?: readonly AnnouncementDef[];
}
