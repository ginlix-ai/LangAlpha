import { isPlatformMode } from '@/config/hostMode';
import { isDesktopShell } from '@/lib/desktop';
import { perOffered } from '@/packs/offered';
import { PAGE_INTROS, introsFor } from './pageIntros';
import { GETTING_STARTED_TASKS, tasksFor } from './gettingStarted';
import type { GettingStartedTaskDef, PageIntroDef } from './types';

export { ANNOUNCEMENTS, announcementsFor } from './announcements';
export { PAGE_INTROS, GETTING_STARTED_TASKS, introsFor, tasksFor };
export * from './types';

/**
 * Tasks offered in this deployment and this app: channel integrations are
 * platform-hosted, the desktop app is offered in a browser, and remote control
 * in the app (whether this Mac can be a computer is the provider's to read).
 */
export const deployedTasksFor = perOffered((offered): GettingStartedTaskDef[] => tasksFor(offered).filter(
  (t) =>
    (!t.platformOnly || isPlatformMode) &&
    (t.offeredOn !== 'browser' || !isDesktopShell()) &&
    (t.offeredOn !== 'thisMac' || isDesktopShell())
));

/** `deployedTasksFor` with the build's packs. */
export const DEPLOYED_TASKS: GettingStartedTaskDef[] = deployedTasksFor();

/** Intros as this deployment shows them: platform-only steps drop off a
 *  self-hosted build. A first step cannot be platform-only, so none empties. */
export const deployedIntrosFor = perOffered((offered): PageIntroDef[] => introsFor(offered).map(
  ({ steps: [first, ...rest], ...intro }) => ({
    ...intro,
    steps: [first, ...rest.filter((s) => !s.platformOnly || isPlatformMode)],
  })
));

/** `deployedIntrosFor` with the build's packs. */
export const DEPLOYED_INTROS: PageIntroDef[] = deployedIntrosFor();
