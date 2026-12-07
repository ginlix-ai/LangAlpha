// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/settingsMeta' {
  import type { PackEntry } from '@/packs/types';
  import type { SettingsMetaPart } from '@/packs/slots/settings';

  const parts: readonly PackEntry<SettingsMetaPart>[];
  export default parts;
}

declare module 'virtual:packs/settings' {
  import type { PackEntry } from '@/packs/types';
  import type { SettingsPart } from '@/packs/slots/settings';

  const parts: readonly PackEntry<SettingsPart>[];
  export default parts;
}
