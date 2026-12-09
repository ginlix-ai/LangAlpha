// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/introMarks' {
  import type { PackEntry } from '@/packs/types';
  import type { IntroMarksPart } from '@/packs/slots/introMarks';

  const parts: readonly PackEntry<IntroMarksPart>[];
  export default parts;
}
