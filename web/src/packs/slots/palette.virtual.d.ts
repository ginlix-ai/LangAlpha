// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/palette' {
  import type { PackEntry } from '@/packs/types';
  import type { PalettePart } from '@/packs/slots/palette';

  const parts: readonly PackEntry<PalettePart>[];
  export default parts;
}
