// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/plugins' {
  import type { PackEntry } from '@/packs/types';
  import type { PluginsPart } from '@/packs/slots/plugins';

  const parts: readonly PackEntry<PluginsPart>[];
  export default parts;
}
