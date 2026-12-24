// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/wakeups' {
  import type { PackEntry } from '@/packs/types';
  import type { WakeupsPart } from '@/packs/slots/wakeups';

  const parts: readonly PackEntry<WakeupsPart>[];
  export default parts;
}
