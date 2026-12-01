// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/bridge' {
  import type { PackEntry } from '@/packs/types';
  import type { BridgePart } from '@/packs/slots/bridge';

  const parts: readonly PackEntry<BridgePart>[];
  export default parts;
}
