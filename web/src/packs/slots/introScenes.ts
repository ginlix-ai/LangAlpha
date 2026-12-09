import type { IntroScene } from '@/pages/Onboarding/engine/introScenes/types';

/** A scene module's scenes, by visual id. */
export type SceneMap = Readonly<Partial<Record<string, IntroScene>>>;

/**
 * The scenes for a pack's intro steps, from `src/packs/<name>/slots/introScenes.ts`.
 * Each loader is a lazy chunk, written `withCopy(() => import('...').then(...), [...])`
 * so the build checks its copy list; visuals that share a module share a loader,
 * so an intro fetches each module once.
 */
export interface IntroScenesPart {
  scenes: Readonly<Record<string, () => Promise<SceneMap>>>;
}
