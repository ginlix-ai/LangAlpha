/**
 * Addresses of the Drive page. The folder or file in view lives in the URL,
 * so a link from a chat, a tool row or another tab opens the same place.
 *
 * `?dir=a/b` is a folder, `?file=a/b/x.md` a file (shown in its folder),
 * `?trash=1` the trash, `?memos=1` every memo (beside a file it opens). On a
 * memo, `?tab=` picks the record, the changes or who wrote what, `?v=` the
 * version shown or compared and `?vs=` what it is compared with. On any
 * file, `?comment=` opens one of its comments, once, and `?comments=open`
 * its comment list, once, at the first answer not read yet. `?pane=1`
 * keeps the file's pane beside a folder or the memo list with nothing in
 * it, so a list a file was open beside stays the width it was. `space`
 * names a team's or the organization's space by id and is left out for the
 * personal one; an agent's link may name it by its folder (`team-<slug>`),
 * which the page writes back as the id.
 */
export interface DriveLocation {
  space?: string | null;
  dir?: string | null;
  file?: string | null;
  trash?: boolean;
  /** The list of every memo, in place of a folder. */
  memos?: boolean;
  /**
   * With no file open, the file's pane kept beside the list, empty: where
   * the person was reading a file and moved to another folder, view or
   * space, the list stays a column until they close the pane. The trash
   * shows no pane and carries this for the place it is left for.
   */
  pane?: boolean;
  /** A version of the open file: shown in place of its head, or the one Changes shows. */
  version?: number | null;
  /** A memo's view other than its document. */
  tab?: MemoTab | null;
  /** The version Changes compares with; null is the one before. */
  against?: number | null;
  /** What of the open file's comments to show, once. */
  ask?: DriveCommentAsk | null;
}

/**
 * What the address asks the open file's comments to show, once: one comment
 * (a chat's link to it), or the list at its first unread answer (a list
 * row's comment marker).
 */
export type DriveCommentAsk = { comment: string } | 'list';

export const MEMO_TABS = ['record', 'changes', 'who'] as const;
export type MemoTab = (typeof MEMO_TABS)[number];

export const DRIVE_ROUTE = '/drive';

export function driveHref(loc: DriveLocation = {}): string {
  const query = driveParams(loc).toString();
  return query ? `${DRIVE_ROUTE}?${query}` : DRIVE_ROUTE;
}

/** A Drive location's query parameters, as `driveHref` writes them; a knowledge base's entry writes a place in it so too. */
export function driveParams(loc: DriveLocation): URLSearchParams {
  const params = new URLSearchParams();
  if (loc.space) params.set('space', loc.space);
  if (loc.trash) params.set('trash', '1');
  else {
    if (loc.memos) params.set('memos', '1');
    if (loc.file) {
      params.set('file', loc.file);
      if (loc.tab) params.set('tab', loc.tab);
      if (loc.version) params.set('v', String(loc.version));
      if (loc.against) params.set('vs', String(loc.against));
      if (loc.ask === 'list') params.set('comments', 'open');
      else if (loc.ask) params.set('comment', loc.ask.comment);
    } else if (loc.dir && !loc.memos) params.set('dir', loc.dir);
  }
  // Through the trash too, which shows no pane: leaving it comes back to the column.
  if (loc.pane && (loc.trash || !loc.file)) params.set('pane', '1');
  return params;
}

/** Folds a path to the Drive's own spelling: no leading, trailing or doubled slash. */
export function cleanDrivePath(path: string | null | undefined): string {
  return (path ?? '').split('/').filter((s) => s && s !== '.').join('/');
}

/** The location a page address names, every part filled in. */
export interface ReadLocation {
  space: string | null;
  /** The folder in view; '' is the space's root. */
  dir: string;
  file: string | null;
  trash: boolean;
  memos: boolean;
  pane: boolean;
  version: number | null;
  tab: MemoTab | null;
  against: number | null;
  ask: DriveCommentAsk | null;
}

function seqParam(value: string | null): number | null {
  const n = Number(value);
  return value && Number.isInteger(n) && n > 0 ? n : null;
}

export function readDriveLocation(params: URLSearchParams): ReadLocation {
  const tab = params.get('tab');
  // A stage 1 link to a file's history (`?history=1`) is its record.
  const legacy = params.get('history') === '1' ? 'record' : null;
  const comment = params.get('comment');
  return {
    space: params.get('space'),
    dir: cleanDrivePath(params.get('dir')),
    file: cleanDrivePath(params.get('file')) || null,
    trash: params.get('trash') === '1',
    memos: params.get('memos') === '1',
    pane: params.get('pane') === '1',
    version: seqParam(params.get('v')),
    tab: MEMO_TABS.find((known) => known === tab) ?? legacy,
    against: seqParam(params.get('vs')),
    ask: comment ? { comment } : params.get('comments') === 'open' ? 'list' : null,
  };
}

/** `loc` with every part filled in and its paths cleaned, as the page reads its address. */
export function fillLocation(loc: DriveLocation): ReadLocation {
  return {
    space: loc.space ?? null,
    dir: cleanDrivePath(loc.dir),
    file: cleanDrivePath(loc.file) || null,
    trash: !!loc.trash,
    memos: !!loc.memos,
    pane: !!loc.pane,
    version: loc.version ?? null,
    tab: loc.tab ?? null,
    against: loc.against ?? null,
    ask: loc.ask ?? null,
  };
}

/**
 * The open file at `path` (renamed or moved) in the view the address had:
 * what a move carries, from the page's own rename or from the change feed.
 * Whether the memo list stays beside it is the page's to decide.
 */
export function withFile(loc: ReadLocation, path: string): DriveLocation {
  return { file: path, tab: loc.tab, version: loc.version, against: loc.against };
}

/**
 * Whether a place is laid out as a column beside the file's pane rather than
 * as the list alone: a file is open, or its pane was kept. One pane at a
 * time (`single`: a phone, a narrow panel) keeps no empty pane.
 */
export function showsPane(loc: DriveLocation, single: boolean): boolean {
  return !loc.trash && (!!loc.file || (!!loc.pane && !single));
}
