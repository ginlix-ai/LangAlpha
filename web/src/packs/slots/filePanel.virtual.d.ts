// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/filePanel' {
  import type { PackEntry } from '@/packs/types';
  import type { FilePanelPart } from '@/packs/slots/filePanel';

  const parts: readonly PackEntry<FilePanelPart>[];
  export default parts;
}
