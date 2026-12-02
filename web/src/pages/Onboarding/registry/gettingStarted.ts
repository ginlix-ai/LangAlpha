import packParts from 'virtual:packs/onboarding';
import { DESKTOP_DOWNLOAD_URL, PLATFORM_URL } from '@/config/supportLinks';
import { COMPUTERS_SETTINGS_URL, openComputersPanel } from '@/pages/ChatAgent/hooks/computerPanelStore';
import { offeredSlot } from '@/packs/offered';
import type { GettingStartedTaskDef } from './types';

type BaseTaskId = 'createWorkspace' | 'firstChat' | 'models' | 'desktopApp' | 'remoteControl' | 'integrations';

/**
 * Base's getting-started checklist, in presentation order: create a PTC
 * workspace and run a first research in it, then model configuration, then
 * the desktop app (from the browser) or remote control of this Mac (in the
 * app), then channel integrations. Tasks complete via a route visit (stamped
 * into prefs), a derived signal (`doneWhen`), or, for an external destination
 * with neither, the click itself; clicking a pending task navigates to `to`.
 */
const BASE_TASKS = [
  {
    id: 'createWorkspace',
    titleKey: 'onboarding.gettingStarted.tasks.createWorkspace.title',
    descKey: 'agents.tour.createWorkspaceTask',
    to: '/chat',
    doneWhen: 'hasWorkspace',
  },
  {
    id: 'firstChat',
    titleKey: 'onboarding.gettingStarted.tasks.firstChat.title',
    descKey: 'onboarding.gettingStarted.tasks.firstChat.desc',
    to: '/chat',
    visitRoute: (p) => /^\/chat\/t\/(?!__default__)/.test(p),
  },
  {
    id: 'models',
    titleKey: 'onboarding.gettingStarted.tasks.models.title',
    descKey: 'onboarding.gettingStarted.tasks.models.desc',
    to: '/settings?tab=model',
    visitRoute: (p, s) => p === '/settings' && new URLSearchParams(s).get('tab') === 'model',
  },
  // A product with no download page has no app to send a browser to.
  ...(DESKTOP_DOWNLOAD_URL ? [{
    id: 'desktopApp' as const,
    titleKey: 'onboarding.gettingStarted.tasks.desktopApp.title',
    descKey: 'onboarding.gettingStarted.tasks.desktopApp.desc',
    to: DESKTOP_DOWNLOAD_URL,
    external: true,
    offeredOn: 'browser' as const,
    doneWhen: 'inDesktopApp' as const,
  }] : []),
  {
    id: 'remoteControl',
    titleKey: 'onboarding.gettingStarted.tasks.remoteControl.title',
    descKey: 'onboarding.gettingStarted.tasks.remoteControl.desc',
    to: COMPUTERS_SETTINGS_URL,
    // The Computers panel mounts with the Settings page and reads its store as
    // it does, so it opens onto the form however the page is reached, and
    // closes onto the list of computers, where this Mac then is.
    open: () => openComputersPanel({ view: 'create', pick: 'thisMac', returnTo: 'settings' }),
    offeredOn: 'thisMac',
    doneWhen: 'thisMacAdded',
  },
  {
    id: 'integrations',
    titleKey: 'onboarding.gettingStarted.tasks.integrations.title',
    descKey: 'onboarding.gettingStarted.tasks.integrations.desc',
    // Platform only, so the portal is configured wherever this task shows.
    to: `${PLATFORM_URL ?? ''}/integrations`,
    external: true,
    platformOnly: true,
  },
] satisfies (GettingStartedTaskDef & { id: BaseTaskId })[];

/** Base's tasks with those of each pack offered where it places them (a pack's pages to tour come first). */
export const tasksFor = offeredSlot<GettingStartedTaskDef>(
  'getting-started tasks',
  BASE_TASKS,
  packParts.flatMap(({ pack, part }) => (part.tasks ?? []).map(({ place, ...entry }) => ({ pack, place, entry }))),
  (task) => task.id,
);

/** Base's tasks with the build's packs' where they place them. */
export const GETTING_STARTED_TASKS: GettingStartedTaskDef[] = tasksFor();
