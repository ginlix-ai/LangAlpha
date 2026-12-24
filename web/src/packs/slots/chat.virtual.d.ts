// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/chat' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatPart } from '@/packs/slots/chat';

  const parts: readonly PackEntry<ChatPart>[];
  export default parts;
}

declare module 'virtual:packs/chatPanels' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatPanelsPart } from '@/packs/slots/chat';

  const parts: readonly PackEntry<ChatPanelsPart>[];
  export default parts;
}

declare module 'virtual:packs/chatTools' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatToolsPart } from '@/packs/slots/chat';

  const parts: readonly PackEntry<ChatToolsPart>[];
  export default parts;
}

declare module 'virtual:packs/chatProgress' {
  import type { PackEntry } from '@/packs/types';
  import type { ChatProgressPart } from '@/packs/slots/chat';

  const parts: readonly PackEntry<ChatProgressPart>[];
  export default parts;
}
