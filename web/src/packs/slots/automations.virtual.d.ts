// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/automations' {
  import type { PackEntry } from '@/packs/types';
  import type { AutomationsPart } from '@/packs/slots/automations';

  const parts: readonly PackEntry<AutomationsPart>[];
  export default parts;
}
