/**
 * What a viewer drawn in the app tells `ViewerPage` about its own content:
 * how a comment is found again, and what a click (`spots`) or selected words
 * (`words`) save, where the viewer takes them. The page does the rest of the
 * comment protocol the same way for every viewer, as a framed HTML file's
 * bridge does it for a page. What the strategies share is in `spotKit`.
 */
import type { AreaAnchor, ArtifactCommentAnchor, BlockAnchor, CellsAnchor, ChartAnchor, PartEntry, RegionAnchor, TextAnchor } from '@/types/artifacts';

import type { Caret } from './glyphs';
import type { Edges } from './pinRoom';

export type { Edges };

/**
 * Where a stored anchor is now: each listed part's spots (null where not
 * found), the words it quotes, or the element it waits in until the viewer
 * draws it, which `show` does on a scroll to it.
 */
export type Found = { parts: (Element[] | null)[] } | { range: Range } | { parked: Element; show?: () => void };

/** A selection the page makes itself: where it starts, and where it reaches for a pointer at (x, y). */
export interface PageSelection {
  start: Caret;
  to(x: number, y: number): Caret | null;
}

/** What a click in the app saves: a Markdown block or a run of code, a range of cells, several as an area, boxes on a picture, or marks on a chart. */
export type SpotAnchor = BlockAnchor | CellsAnchor | AreaAnchor | RegionAnchor | ChartAnchor;

/** What a click or a drag picks, in a viewer whose content has spots: a Markdown block, a line of code, a range of cells. */
export interface SpotPicker {
  /**
   * The spot a click on `target`, at (x, y), picks, or null where nothing
   * takes a comment. Most spots are the elements under the pointer; one read
   * off what the viewer draws (a block of a PDF page) is found by the point.
   */
  spotAt(target: Element, x: number, y: number): Element | null;
  /** The spots a box dragged over the content touches, in document order. */
  spotsIn(box: Edges): Element[];
  /** What the outline under the pointer names a spot by. */
  labelOf(spot: Element): string | null;
  /**
   * The anchor that one spot, or several in document order, save. Several
   * are listed one by one, in the order given, so the page can grow or
   * shrink the list part by part; past the API's limit the rest are counted.
   */
  anchorOf(spots: Element[]): SpotAnchor | null;
  /** The boxes a spot occupies now, in client coordinates; none while it is not laid out. */
  rectsOf(spot: Element): DOMRect[];
  /**
   * Spots in document order cut into the parts an anchor of them lists, in a
   * viewer where one part spans several (a run of code lines). Left out,
   * each spot is a part.
   */
  partsIn?(spots: Element[]): Element[][];
  /**
   * Whether `part` holds `spot`, itself included, where spots nest by more
   * than the DOM: a sheet's range stands as an element of its own, and holds
   * the cells and ranges inside it. Left out, the DOM's nesting.
   */
  holds?(part: Element, spot: Element): boolean;
  /**
   * What a box dragged from `from` picks, in a viewer whose spots are drawn
   * rather than found (a box on an image or a PDF page): the spot it draws,
   * or none. Left out, a drag picks the spots it touches (`spotsIn`).
   */
  draw?(box: Edges, from: { x: number; y: number }): Element[];
  /** A click at (x, y) on no spot, as a spot of its own (a point on an image); left out, such a click picks nothing. */
  pointAt?(x: number, y: number): Element | null;
  /**
   * `anchor` with `away`, parts the draft holds that are not on the page now,
   * kept, in a viewer that takes a part off the page while it is out of view
   * (a chart's marks off the span shown); with no anchor, `away` alone. Left
   * out, a part not found again leaves with any change, as a document's does
   * once the file changed.
   */
  withAway?(anchor: SpotAnchor | null, away: PartEntry[]): SpotAnchor;
}

export interface SpotStrategy {
  /** Where an anchor is now, or null where nothing of it is. */
  find(anchor: ArtifactCommentAnchor): Found | null;
  /**
   * A pass of `find`s starts, after which the content may have changed: a
   * strategy that reads the whole content once for every anchor of a pass
   * lets go of the last pass's reading here.
   */
  fresh?(): void;
  /** A pass of `find`s has ended: what none of its anchors named can go now, not a pass later. */
  settled?(): void;
  /** The page is let go: what the strategy laid over the content goes with it, since the content may outlive it. */
  dispose?(): void;
  /**
   * Calls `moved` whenever the content moves under the viewport with no
   * scroll, resize or change to its nodes (a chart panned or zoomed), after
   * which every anchor is found again. Returns the teardown.
   */
  watch?(moved: () => void): () => void;
  /** Left out where nothing is clicked or drawn: every drag is then the browser's own selection. */
  spots?: SpotPicker;
  /** The anchor of words selected in the content, already grown to whole words; left out where words take none (a sheet's cells). */
  words?(range: Range): TextAnchor | null;
  /**
   * Whether a press at (x, y), on no letter, still selects words: inside a
   * block of text, between its lines or past a line's end. Left out, only a
   * press on a letter does.
   */
  selects?(x: number, y: number): boolean;
  /**
   * The selection a press at (x, y) starts, in a viewer whose words are laid
   * one by one over a picture of the page (a PDF): a press between two of
   * them starts no selection of the browser's, so the page makes it. Left
   * out, or null, the browser's own serves, as in text that flows.
   */
  selection?(x: number, y: number): PageSelection | null;
  /** The part of selected words one comment holds, where that is less than all (a PDF's, the page they start on); left out, all of them. */
  clip?(range: Range): Range;
}
