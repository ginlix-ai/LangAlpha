// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/automationCards' {
  import type { PackEntry } from '@/packs/types';
  import type { AutomationCardsPart } from '@/packs/slots/automationCards';

  const parts: readonly PackEntry<AutomationCardsPart>[];
  export default parts;
}
