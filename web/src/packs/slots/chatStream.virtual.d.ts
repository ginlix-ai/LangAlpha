// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/chatStream' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatStreamPart } from '@/packs/slots/chatStream';

  const parts: readonly PackEntry<ChatStreamPart>[];
  export default parts;
}
