import type { TFunction } from 'i18next';
import type { ArtifactCommentAnchor, PartEntry } from '@/types/artifacts';
import type { PackTarget } from './filePanel';

/** A new comment's spot as its box names it, and what it holds under the name. */
export interface AnchorHeading {
  label: string;
  quote: string | null;
}

/** What one kind of anchor is to the comment UI. */
export interface AnchorFacets<A extends ArtifactCommentAnchor = ArtifactCommentAnchor, P extends PartEntry = PartEntry> {
  /** What names the spot in a line: its label, or where cells are. */
  place(anchor: A): string | undefined;
  /** The entries it lists its parts by, in its order, when it lists every part it holds; else null. */
  partEntries(anchor: A): P[] | null;
  /** What tells one of its parts from another, whatever a part has gained since it was listed (a picture). */
  partKey(part: P): string;
  /** Each part by a short name, for a spot that is a list of parts. */
  partLabels(anchor: A, t: TFunction): string[] | null;
  heading(t: TFunction, anchor: A): AnchorHeading;
  /** Where a comment is, as its card's spot line says it. */
  phrase(t: TFunction, anchor: A): string;
  /** How the layer outlines it: as one element, each part of a list, or not at all (words are marked in the page). */
  outline: 'one' | 'list' | 'words';
}

/** Facets for one anchor kind, typed by it: the comment UI hands them only anchors of that kind. */
export function anchorFacets<A extends ArtifactCommentAnchor, P extends PartEntry>(facets: AnchorFacets<A, P>): AnchorFacets {
  return facets as unknown as AnchorFacets;
}

/** Where a comment's target is, as opening it needs. */
export interface CommentPlace {
  path: string;
  workspaceId: string;
}

/**
 * A kind of thing comments are kept on that a pack adds (a chart), by the
 * record kind the server keeps it under.
 */
export interface CommentTargetKind {
  /** What a line names one by: "NVDA · 1D"; its path where it cannot read one. */
  title(path: string): string;
  /**
   * The pack tab a comment on one opens on, with that comment brought forward
   * when `commentId` is given (a phone's page is told it apart); null for a
   * path no tab could show.
   */
  opens(place: CommentPlace, commentId?: string): PackTarget | null;
  /**
   * Others about the same subject in other views (a chart's other
   * timeframes), whose comments the list names beside its own.
   */
  siblings?: {
    /** What they share, which the server lists them by; null for a path with none. */
    group(path: string): string | null;
    /** Where one sorts among them. */
    order(path: string): number;
    /** Its view, as its own toolbar says it: "1H". */
    label(path: string): string;
  };
}

/**
 * What a pack adds to comments, from `src/packs/<name>/slots/commentAnchors.ts`:
 * the kinds of target it keeps comments on and the anchors its viewers pin
 * them by. Read apart from the viewers, by whatever names or opens a comment.
 */
export interface CommentAnchorsPart {
  targets?: Readonly<Record<string, CommentTargetKind>>;
  anchors?: Readonly<Record<string, AnchorFacets>>;
}
