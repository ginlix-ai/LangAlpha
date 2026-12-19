/**
 * What each kind of anchor is to the comment UI, in one table: a new base
 * kind does not compile until every facet says what it does for it, and a
 * pack's viewer brings the facets of its own (`virtual:packs/commentAnchors`).
 */
import type { TFunction } from 'i18next';
import anchorParts from 'virtual:packs/commentAnchors';
import { mergeLookup } from '@/packs/merge';
import type { AnchorFacets, AnchorHeading } from '@/packs/slots/commentAnchors';
import type {
  AreaAnchor, ArtifactCommentAnchor, ArtifactCommentAreaElement, ArtifactCommentCellRange, ArtifactCommentRegionBox, BaseCommentAnchor,
  BlockAnchor, CellsAnchor, PartEntry, RegionAnchor,
} from '@/types/api';
import { oneLine } from './commentModel';

type Kind = BaseCommentAnchor['kind'];
type Heading = AnchorHeading;

/** The entry each kind that lists its parts lists them by. */
interface Parts {
  area: ArtifactCommentAreaElement;
  cells: ArtifactCommentCellRange;
  region: ArtifactCommentRegionBox;
}
type PartOf<K extends Kind> = K extends keyof Parts ? Parts[K] : never;

type Facets<A extends ArtifactCommentAnchor, P extends PartEntry = PartEntry> = AnchorFacets<A, P>;

/** Cells by where they are, as a sheet names them: "Model!D3:D6, F3:F6", or the ranges alone in a CSV. */
function cellsPlace(anchor: CellsAnchor): string {
  const names = anchor.ranges.map((r) => r.range).join(', ');
  if (!anchor.sheet) return names;
  const sheet = /^[A-Za-z_][A-Za-z0-9_.]*$/.test(anchor.sheet) ? anchor.sheet : `'${anchor.sheet.replace(/'/g, "''")}'`;
  return `${sheet}!${names}`;
}

/**
 * A Markdown block by its words: blocks under one heading share it as their
 * label, so the label alone would name every paragraph there alike.
 */
function blockName(block: { lines?: string; label?: string; quote?: string }): string {
  return block.quote ?? block.label ?? block.lines ?? '';
}

/** A block named by nothing in the file (a line outside any function) is named by its lines: "On line 6", "On lines 6-8". */
function onLines(t: TFunction, lines: string): string {
  return lines.includes('-') ? t('pageViewer:comments.onLines', { lines }) : t('pageViewer:comments.onLine', { line: lines });
}

/** An area by its size, the composer's header: "Selected area · 3 elements". */
export function areaTitle(t: TFunction, anchor: Pick<ArtifactCommentAnchor, 'count' | 'elements'>): string {
  return t('pageViewer:comments.areaTitle', { count: anchor.count ?? anchor.elements?.length ?? 0 });
}

/**
 * One box or point by itself, as a draft's heading and a card's spot line
 * name it. A block picked on a PDF page is named by its words, as words
 * selected there are.
 */
function regionPhrase(t: TFunction, a: RegionAnchor): string {
  if (a.boxes.length > 1) return t('pageViewer:comments.partsTitle', { count: a.boxes.length });
  const [box] = a.boxes as [ArtifactCommentRegionBox];
  if (box.w === 0) return t('pageViewer:comments.onPoint');
  if (box.quote) return t('pageViewer:comments.onQuote', { quote: oneLine(box.quote, 36) });
  return box.page ? t('pageViewer:comments.onBoxOnPage', { page: box.page }) : t('pageViewer:comments.onBox');
}

/** A new comment on one picked block: its page, with its words under it, as selected words are headed. */
function regionHeading(t: TFunction, a: RegionAnchor): Heading {
  const [box] = a.boxes;
  if (a.boxes.length !== 1 || !box?.quote) return { label: regionPhrase(t, a), quote: null };
  return {
    label: box.page ? t('pageViewer:comments.onPage', { page: box.page }) : t('pageViewer:comments.onBox'),
    quote: t('chatView:chat.artifactComments.message.quote', { quote: box.quote }),
  };
}

const onLabel = (t: TFunction, label: string) => t('pageViewer:comments.onLabel', { label });
const onElement = (t: TFunction) => t('pageViewer:comments.onElement');

/** A spot named by its label where it has one, else as `unnamed` names it. */
function byLabel<A extends { label?: string }>(unnamed: (t: TFunction, anchor: A) => string) {
  return {
    place: (a: A) => a.label,
    heading: (t: TFunction, a: A): Heading => ({ label: a.label ? onLabel(t, a.label) : unnamed(t, a), quote: null }),
    phrase: (t: TFunction, a: A) => (a.label ? onLabel(t, oneLine(a.label, 60)) : unnamed(t, a)),
  };
}

/** For a kind that lists no parts, whose parts are never told apart. */
const UNLISTED = { partEntries: () => null, partKey: () => '' };

const KINDS = {
  element: {
    ...byLabel(onElement),
    ...UNLISTED,
    partLabels: (a) => [a.label ?? a.quote ?? a.path ?? ''],
    outline: 'one',
  },
  named: { ...byLabel(onElement), ...UNLISTED, partLabels: () => null, outline: 'words' },
  // Words are named by the place they are in (the tile's label, else the
  // nearest heading, or a PDF's page) and quoted: they are what the owner means.
  text: {
    place: (a) => a.label,
    ...UNLISTED,
    partLabels: () => null,
    heading: (t, a) => ({
      label: a.label ? onLabel(t, a.label) : a.page ? t('pageViewer:comments.onPage', { page: a.page }) : t('pageViewer:comments.onText'),
      quote: a.quote ? t('chatView:chat.artifactComments.message.quote', { quote: a.quote }) : null,
    }),
    phrase: (t, a) => (a.quote ? t('pageViewer:comments.onQuote', { quote: oneLine(a.quote, 36) }) : t('pageViewer:comments.onText')),
    outline: 'words',
  },
  block: {
    ...byLabel((t, a: BlockAnchor) => onLines(t, a.lines)),
    ...UNLISTED,
    partLabels: (a) => [blockName(a)],
    outline: 'one',
  },
  // A drag too large to list counts the parts past its first ones, and is no list a click grows.
  area: {
    ...byLabel<AreaAnchor>(areaTitle),
    partEntries: (a) => (a.elements.length >= 2 && a.count === a.elements.length ? a.elements : null),
    partKey: (e) => JSON.stringify([e.path, e.lines, e.quote]),
    partLabels: (a) => a.elements.map((e) => (e.lines ? blockName(e) : (e.label ?? e.quote ?? e.path ?? ''))),
    heading: (t, a) => ({
      label: listsEvery(a) ? t('pageViewer:comments.partsTitle', { count: a.elements.length }) : areaTitle(t, a),
      quote: a.label ?? null,
    }),
    outline: 'list',
  },
  // Cells have no label: their place names them. A range is listed by its
  // name and the start of what it showed, as the name alone reads the same
  // in every sheet.
  cells: {
    place: cellsPlace,
    partEntries: (a) => a.ranges,
    partKey: (r) => r.range,
    partLabels: (a) => a.ranges.map((r) => (r.values ? `${r.range} · ${oneLine(r.values, 24)}` : r.range)),
    heading: (t, a) => ({ label: onLabel(t, cellsPlace(a)), quote: a.ranges[0]?.values ?? null }),
    phrase: (t, a) => onLabel(t, oneLine(cellsPlace(a), 60)),
    outline: 'list',
  },
  // Boxes are named by their order and page: what they hold is in the picture. A block picked on a page is
  // named by the start of its words.
  region: {
    place: () => undefined,
    partEntries: (a) => a.boxes,
    partKey: (b) => `${b.page ?? ''}|${b.x}|${b.y}|${b.w}|${b.h}`,
    partLabels: (a, t) => a.boxes.map((b, i) => {
      const n = i + 1;
      if (b.w === 0) return t('pageViewer:comments.partPoint', { n });
      if (b.quote) return oneLine(b.quote, 36);
      return b.page ? t('pageViewer:comments.partBoxOnPage', { n, page: b.page }) : t('pageViewer:comments.partBox', { n });
    }),
    heading: regionHeading,
    phrase: regionPhrase,
    outline: 'list',
  },
} satisfies { [K in Kind]: Facets<Extract<ArtifactCommentAnchor, { kind: K }>, PartOf<K>> };

/** Base's kinds and each selected pack's; a kind two of them claim fails at load. */
const ALL_KINDS = mergeLookup<AnchorFacets>(
  'comment anchors',
  KINDS as unknown as Readonly<Record<string, AnchorFacets>>,
  anchorParts.map(({ pack, part }) => ({ pack, entries: part.anchors })),
);

/**
 * An anchor of a kind no viewer in this build pins by (a pack's this build
 * does not carry): a spot named by nothing, listing no parts, never outlined.
 */
const UNKNOWN: AnchorFacets = {
  place: () => undefined,
  ...UNLISTED,
  partLabels: () => null,
  heading: (t) => ({ label: onElement(t), quote: null }),
  phrase: (t) => onElement(t),
  outline: 'words',
};

function facets<A extends ArtifactCommentAnchor>(anchor: A): Facets<A> {
  const kind: string = anchor.kind;
  return (Object.hasOwn(ALL_KINDS, kind) ? ALL_KINDS[kind] : UNKNOWN) as unknown as Facets<A>;
}

export function anchorLabel(anchor: ArtifactCommentAnchor): string | undefined {
  return facets(anchor).place(anchor);
}

export function partEntries(anchor: ArtifactCommentAnchor): PartEntry[] | null {
  return facets(anchor).partEntries(anchor);
}

/** What tells one part `anchor` lists from another, as its kind tells them apart. */
export function partKey(anchor: ArtifactCommentAnchor, part: PartEntry): string {
  return facets(anchor).partKey(part);
}

/**
 * An area that lists every part it holds, or a sheet's cells, which list
 * every range: what a modifier click grows or shrinks, and a chip's close
 * takes a part out of. As the page's bridge decides it (`listsEvery`).
 */
export function listsEvery(anchor: ArtifactCommentAnchor): boolean {
  return partEntries(anchor) !== null;
}

export function outlineOf(anchor: ArtifactCommentAnchor): Facets<ArtifactCommentAnchor>['outline'] {
  return facets(anchor).outline;
}

/**
 * The parts a spot is a list of, by their labels, in the order the anchor
 * lists them: an element's comment is a list of one, an area that lists
 * every part it holds a list of those. A modifier click adds to such a list
 * or takes a part out. Null for words, and for an area too large to list,
 * which a modifier click starts afresh.
 */
export function partLabels(t: TFunction, anchor: ArtifactCommentAnchor): string[] | null {
  const kind = facets(anchor);
  return kind.outline === 'list' && !listsEvery(anchor) ? null : kind.partLabels(anchor, t);
}

export function draftHeading(t: TFunction, anchor: ArtifactCommentAnchor): Heading {
  return facets(anchor).heading(t, anchor);
}

export function spotPhrase(t: TFunction, anchor: ArtifactCommentAnchor): string {
  return facets(anchor).phrase(t, anchor);
}
