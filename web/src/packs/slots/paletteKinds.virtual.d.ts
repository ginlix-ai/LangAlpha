// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/paletteKinds' {
  import type { PackEntry } from '@/packs/types';
  import type { PaletteKindsPart } from '@/packs/slots/paletteKinds';

  const parts: readonly PackEntry<PaletteKindsPart>[];
  export default parts;
}
