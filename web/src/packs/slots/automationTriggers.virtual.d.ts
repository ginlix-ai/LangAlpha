// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/automationTriggers' {
  import type { PackEntry } from '@/packs/types';
  import type { AutomationTriggersPart } from '@/packs/slots/automationTriggers';

  const parts: readonly PackEntry<AutomationTriggersPart>[];
  export default parts;
}
