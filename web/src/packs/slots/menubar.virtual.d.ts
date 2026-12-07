// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/menubar' {
  import type { PackEntry } from '@/packs/types';
  import type { MenubarPart } from '@/packs/slots/menubar';

  const parts: readonly PackEntry<MenubarPart>[];
  export default parts;
}
