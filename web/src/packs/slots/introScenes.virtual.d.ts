// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/introScenes' {
  import type { PackEntry } from '@/packs/types';
  import type { IntroScenesPart } from '@/packs/slots/introScenes';

  const parts: readonly PackEntry<IntroScenesPart>[];
  export default parts;
}
