// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/automationForms' {
  import type { PackEntry } from '@/packs/types';
  import type { AutomationFormsPart } from '@/packs/slots/automationForms';

  const parts: readonly PackEntry<AutomationFormsPart>[];
  export default parts;
}
