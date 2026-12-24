// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/desktopSettings' {
  import type { PackEntry } from '@/packs/types';
  import type { DesktopSettingsPart } from '@/packs/slots/desktopSettings';

  const parts: readonly PackEntry<DesktopSettingsPart>[];
  export default parts;
}
