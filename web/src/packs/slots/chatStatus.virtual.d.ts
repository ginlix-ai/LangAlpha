// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/chatStatus' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatStatusPart } from '@/packs/slots/chatStatus';

  const parts: readonly PackEntry<ChatStatusPart>[];
  export default parts;
}
