import { use } from 'react';
import packScenes from 'virtual:packs/introScenes';
import type { BaseIntroVisualId, IntroVisualId, PageIntroDef } from '../../registry';
import type { IntroScene } from './types';
import { withCopy } from '@/i18n';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import type { SceneMap } from '@/packs/slots/introScenes';

export type { IntroScene } from './types';

type SceneLoader = () => Promise<SceneMap>;

// Each loader is a lazy chunk. An intro fetches the chunks its steps map to
// and no others, so it downloads only the scenes it plays, and a What's New
// downloads none. Most intros take one module; the chat intro takes two and
// the thread intro three, one for each part of the app they show, and more
// where a pack adds a step with a module of its own.
const chat = withCopy(() => import('./chat').then((m): SceneMap => m.chatScenes), ['chatView', 'filePanel', 'toolArtifact']);
const share = withCopy(() => import('./share').then((m): SceneMap => m.shareScenes), [
  'chatView', 'filePanel', 'publish', 'toolArtifact',
]);
const workspaces = withCopy(() => import('./workspaces').then((m): SceneMap => m.workspaceScenes), ['computers']);
const threadFiles = withCopy(() => import('./threadFiles').then((m): SceneMap => m.threadFileScenes), [
  'filePanel', 'toolArtifact',
]);
const thread = withCopy(() => import('./thread').then((m): SceneMap => m.threadScenes), [
  'filePanel', 'toolArtifact',
]);
const automations = withCopy(() => import('./automations').then((m): SceneMap => m.automationScenes), [
  'automation', 'toolArtifact',
]);

const BASE_MODULES = {
  twoModes: chat,
  chiefOfStaffAnswer: chat,
  analystThread: chat,
  shareThread: share,
  workspaceGrid: workspaces,
  createWorkspace: workspaces,
  filePanel: threadFiles,
  memory: thread,
  automationTrigger: automations,
  automationAsk: automations,
  automationFeed: automations,
  automationDelivery: automations,
} satisfies Record<BaseIntroVisualId, SceneLoader>;

function sceneModules(): ReadonlyMap<IntroVisualId, SceneLoader> {
  const owners = new KeyOwners('intro scenes');
  const modules = new Map<IntroVisualId, SceneLoader>();
  for (const [visual, load] of Object.entries(BASE_MODULES)) {
    owners.claim(visual, BASE_OWNER);
    modules.set(visual, load);
  }
  for (const { pack, part } of packScenes) {
    for (const [visual, load] of Object.entries(part.scenes)) {
      owners.claim(visual, pack);
      modules.set(visual, load);
    }
  }
  return modules;
}

const MODULES = sceneModules();

export const INTRO_VISUALS: IntroVisualId[] = [...MODULES.keys()];

/**
 * The intro without the steps whose visual no scene is registered for, or
 * null when that leaves none: a step is only ever shown with its scene.
 */
export function playableIntro(intro: PageIntroDef): PageIntroDef | null {
  const [first, ...rest] = intro.steps.filter((step) => MODULES.has(step.visual));
  if (!first) return null;
  if (first === intro.steps[0] && rest.length === intro.steps.length - 1) return intro;
  return { ...intro, steps: [{ ...first, platformOnly: false }, ...rest] };
}

const loaded = new Map<IntroVisualId, IntroScene>();
const loads = new Map<string, Promise<void>>();

async function loadScene(visual: IntroVisualId): Promise<void> {
  const load = MODULES.get(visual);
  if (!load) return;
  try {
    const scene = (await load())[visual];
    if (scene) loaded.set(visual, scene);
  } catch {
    // Left out rather than thrown: the intro still opens, with its copy and an
    // empty visual panel. A deploy's dead chunk is caught by the page's
    // stale-build recovery, which watches the failed request itself.
  }
}

/** Fetches the scenes for these visuals; one promise per list, kept for `use`. */
export function loadIntroScenes(visuals: readonly IntroVisualId[]): Promise<void> {
  const key = visuals.join();
  let load = loads.get(key);
  if (!load) {
    load = Promise.all(visuals.map(loadScene)).then(() => {});
    loads.set(key, load);
  }
  return load;
}

/** The scenes for these visuals, in order, suspending until they are in. */
export function useIntroScenes(visuals: readonly IntroVisualId[]): (IntroScene | undefined)[] {
  // Read straight from the cache once loaded, so a remount never suspends.
  if (!visuals.every((v) => loaded.has(v))) use(loadIntroScenes(visuals));
  return visuals.map((v) => loaded.get(v));
}
