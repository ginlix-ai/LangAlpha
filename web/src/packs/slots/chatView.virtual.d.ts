// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/chatView' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatViewPart } from '@/packs/slots/chatView';

  const parts: readonly PackEntry<ChatViewPart>[];
  export default parts;
}
