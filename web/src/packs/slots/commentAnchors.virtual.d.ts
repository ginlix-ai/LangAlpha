// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/commentAnchors' {
  import type { PackEntry } from '@/packs/types';
  import type { CommentAnchorsPart } from '@/packs/slots/commentAnchors';

  const parts: readonly PackEntry<CommentAnchorsPart>[];
  export default parts;
}
