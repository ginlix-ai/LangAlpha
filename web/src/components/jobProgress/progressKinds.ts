import progressParts from 'virtual:packs/chatProgress';
import { mergeNamespaced } from '@/packs/merge';
import type { ProgressKind } from '@/packs/slots/chat';

/**
 * The `<name>` of a pack's `<pack>.<name>` kind, as the server's `_KIND`
 * takes it: a record of any other kind is dropped before it reaches a page,
 * so a renderer for one would never draw.
 */
const KIND_NAME = /^[a-z][a-z0-9_]*$/;

/**
 * The packs' progress renderers by kind. Each pack draws only its own
 * `<pack>.<name>` kinds, refused at load when the server would drop the
 * kind; any other kind, and every kind of a pack this build does not carry,
 * draws as the generic line. Not filtered by the packs the server runs: a
 * slot is drawn as it arrives.
 */
const KINDS = mergeNamespaced(
  'progress kinds',
  progressParts.map(({ pack, part }) => ({ pack, entries: part.kinds })),
  KIND_NAME,
);

export function progressKind(kind: string): ProgressKind | undefined {
  return Object.hasOwn(KINDS, kind) ? KINDS[kind] : undefined;
}
