import anchorParts from 'virtual:packs/commentAnchors';
import { mergeLookup } from '@/packs/merge';
import type { CommentTargetKind } from '@/packs/slots/commentAnchors';

/**
 * The kinds of thing comments are kept on that the packs add (a chart), by
 * the record kind the server keeps them under. Base's own, a workspace file
 * and a Drive file, are opened and named where they are read.
 */
const TARGETS = mergeLookup<CommentTargetKind | null>(
  'comment targets',
  { file: null, drive: null },
  anchorParts.map(({ pack, part }) => ({ pack, entries: part.targets })),
);

/** The kinds the packs add, which a view that opens comments opens with its file opener. */
export const PACK_COMMENT_TARGETS: readonly string[] = Object.keys(TARGETS).filter((kind) => TARGETS[kind]);

/** A pack's kind of comment target; none for base's own or one this build does not carry. */
export function commentTargetKind(kind: string): CommentTargetKind | undefined {
  return Object.hasOwn(TARGETS, kind) ? (TARGETS[kind] ?? undefined) : undefined;
}

/** One opener under every kind the packs add, beside a view's own. */
export function packCommentOpeners<F>(open: F): Readonly<Record<string, F>> {
  return Object.fromEntries(PACK_COMMENT_TARGETS.map((kind) => [kind, open]));
}
