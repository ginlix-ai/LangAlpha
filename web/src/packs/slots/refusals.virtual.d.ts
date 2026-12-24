// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/refusals' {
  import type { PackEntry } from '@/packs/types';
  import type { RefusalsPart } from '@/packs/slots/refusals';

  const parts: readonly PackEntry<RefusalsPart>[];
  export default parts;
}
