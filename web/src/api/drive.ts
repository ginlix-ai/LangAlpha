import { api, ApiError, delay, type TransferProgress } from '@/api/client';
import { apiErrorDetailMessage, apiErrorObject, apiErrorStatus } from '@/api/errors';
import { DriveUploadFailed, getContentLink } from '@/api/driveUploads';
import { authSessionCheck } from '@/lib/authResets';
import { clickDownload, downloadBlob, imageUrl } from '@/lib/inertUrl';
import {
  DRIVE_ERROR_TYPES,
  type DriveAttribution,
  type DriveChanges,
  type DriveClearShown,
  type DriveCommentCounts,
  type DriveEntry,
  type DriveErrorType,
  type DriveLinks,
  type DriveMemoPage,
  type DriveMemoQuery,
  type DriveMemoStatus,
  type DriveRecordEvent,
  type DriveRecordPage,
  type DriveRecordVersion,
  type DriveSpace,
  type DriveTrashPage,
  type DriveUsage,
  type DriveVersion,
  type DriveVersions,
  type DriveVersionText,
} from '@/types/drive';
import type { FileGrant } from '@/types/api';

const BASE = '/api/v1/drive';

/** Sent with every save from one open editor, so its saves are one version. */
export const SITTING_HEADER = 'X-Drive-Sitting';

const at = (space: string, route: string) => `${BASE}/${encodeURIComponent(space)}/${route}`;

/** The Drive error type a failed call answered, or null for any other failure. */
export function driveErrorType(err: unknown): DriveErrorType | null {
  if (err instanceof DriveUploadFailed) return err.type;
  const type = apiErrorObject(err)?.type;
  return DRIVE_ERROR_TYPES.find((known) => known === type) ?? null;
}

/** The rule a name or path breaks (`invalid_path`), or null where the server named none. */
export function driveNameRule(err: unknown): string | null {
  const reason = apiErrorObject(err)?.reason;
  return typeof reason === 'string' ? reason : null;
}

/** The file that stands where a folder on the way is needed (`not_folder`), or null where the server named none. */
export function driveBlockedBy(err: unknown): string | null {
  const path = apiErrorObject(err)?.blocked_by;
  return typeof path === 'string' ? path : null;
}

/**
 * The server's own sentence for a refusal (`x already exists`, `cannot be
 * restored beside ...`), shown where the person acted. English only: the API
 * does not localize it.
 */
export function driveErrorMessage(err: unknown): string | null {
  if (err instanceof DriveUploadFailed) return err.message || null;
  return apiErrorDetailMessage(err);
}

/** Whether a save was refused because the file is no longer the one the editor loaded. */
export function isChangedRefusal(err: unknown): boolean {
  return apiErrorStatus(err) === 412;
}

/** A space as a server from before shared spaces may list it. */
type ListedSpace = Omit<DriveSpace, 'folder' | 'manager' | 'usage' | 'purpose' | 'can_publish' | 'team_id'> & {
  folder?: string;
  manager?: boolean;
  purpose?: DriveSpace['purpose'];
  can_publish?: boolean;
  team_id?: string | null;
  usage: Omit<DriveUsage, 'pool_bytes'> & { pool_bytes?: number | null };
};

/**
 * Every space, the knowledge bases included, filled in where the server
 * lists only personal ones: there a space's folder is its kind, the caller
 * manages it, its bytes are its own, and it holds files, not published entries.
 */
export async function getSpaces(): Promise<DriveSpace[]> {
  const { data } = await api.get<{ spaces: ListedSpace[] }>(`${BASE}/spaces`, { params: { purpose: 'all' } });
  return data.spaces.map((s) => ({
    ...s,
    folder: s.folder ?? s.kind,
    manager: s.manager ?? true,
    purpose: s.purpose ?? 'files',
    can_publish: s.can_publish ?? false,
    team_id: s.team_id ?? null,
    usage: { ...s.usage, pool_bytes: s.usage.pool_bytes ?? null },
  }));
}

export async function listEntries(space: string, path: string, recursive = false): Promise<DriveEntry[]> {
  const params: Record<string, string | boolean> = { path };
  if (recursive) params.recursive = true;
  const { data } = await api.get<{ entries: DriveEntry[] }>(at(space, 'entries'), { params });
  return data.entries;
}

export async function getEntry(space: string, path: string): Promise<DriveEntry> {
  const { data } = await api.get<DriveEntry>(at(space, 'entry'), { params: { path } });
  return data;
}

/** An entry by its id, wherever it is now: a file renamed or moved keeps its id. */
export async function getEntryById(space: string, id: string): Promise<DriveEntry> {
  const { data } = await api.get<DriveEntry>(at(space, 'entry'), { params: { id } });
  return data;
}

/** Where a file's bytes are read: its head, or one version of it. */
export function contentUrl(space: string): string {
  return at(space, 'content');
}

export function contentParams(entryId: string, seq?: number | null): Record<string, string | number> {
  return seq ? { id: entryId, seq } : { id: entryId };
}

/** A text file's content and the hash of the bytes it came from (the save's `If-Match`). */
export async function readText(space: string, entryId: string, seq?: number | null): Promise<{ content: string; sha: string | null }> {
  const res = await api.get<string>(contentUrl(space), {
    params: contentParams(entryId, seq),
    responseType: 'text',
    cache: 'no-store',
  });
  return { content: res.data, sha: etagValue(res.headers.etag) };
}

export async function readBytes(space: string, entryId: string, seq?: number | null): Promise<{ buffer: ArrayBuffer; sha: string | null }> {
  const res = await api.get<ArrayBuffer>(contentUrl(space), {
    params: contentParams(entryId, seq),
    responseType: 'arraybuffer',
    cache: 'no-store',
  });
  return { buffer: res.data, sha: etagValue(res.headers.etag) };
}

/** The prefix an HTML file is framed under, by its path in the space, with the files it names. */
export async function createPageGrant(space: string, entryId: string): Promise<FileGrant> {
  const { data } = await api.post<FileGrant>(at(space, 'page-grant'), undefined, { params: { id: entryId } });
  return data;
}

/** Whether a framed page's address answers with a page: its grant is the whole of the credential, so no session goes with it. */
export async function pageAnswers(url: string): Promise<boolean> {
  try {
    return (await fetch(url, { method: 'HEAD' })).ok;
  } catch {
    return false;
  }
}

/** The space's files shared by link now. */
export async function getDriveLinks(space: string): Promise<DriveLinks> {
  const { data } = await api.get<{ links: DriveLinks }>(at(space, 'links'));
  return data.links;
}

/** Open comments and unread answers per file, only for files with one of the two. */
export async function getCommentCounts(space: string): Promise<DriveCommentCounts> {
  const { data } = await api.get<{ entries: DriveCommentCounts }>(at(space, 'comment-counts'));
  return data.entries ?? {};
}

/**
 * A file by its path, as a URL an `<img>` shows it through: an image a
 * Markdown file in the Drive embeds, never run as a page on the app's origin
 * (`lib/inertUrl`).
 */
export async function objectUrlAt(space: string, path: string): Promise<string> {
  const res = await api.get<Blob>(contentUrl(space), { params: { path }, responseType: 'blob' });
  return imageUrl(res.data);
}

export function etagValue(header: string | undefined): string | null {
  if (!header) return null;
  return header.replace(/^W\//, '').replace(/"/g, '').trim().toLowerCase() || null;
}

export interface SaveOptions {
  /** The hash of the content the editor loaded; the save is refused (412) if the file moved on. */
  ifMatch?: string | null;
  /** The path must be free (409 `exists` otherwise). */
  ifNoneMatch?: boolean;
  sitting?: string | null;
  note?: string | null;
  contentType?: string;
  signal?: AbortSignal;
  onProgress?: (event: TransferProgress) => void;
  /** The server is busy holding other uploads: the save goes again after `ms`. */
  onBusy?: (ms: number) => void;
}

export async function saveFile(space: string, path: string, body: Blob, opts: SaveOptions = {}): Promise<DriveEntry> {
  const headers: Record<string, string> = {
    // Unlabelled, the server names the type from the file's name.
    'Content-Type': opts.contentType || 'application/octet-stream',
  };
  if (opts.ifMatch) headers['If-Match'] = `"${opts.ifMatch}"`;
  if (opts.ifNoneMatch) headers['If-None-Match'] = '*';
  if (opts.sitting) headers[SITTING_HEADER] = opts.sitting;
  const params: Record<string, string> = { path };
  if (opts.note) params.note = opts.note;
  // A save waiting out a busy server is the account's that started it: after a sign-out it never goes again.
  const current = authSessionCheck();
  for (let attempt = 0; ; attempt++) {
    try {
      const { data } = await api.put<DriveEntry>(at(space, 'content'), body, {
        params,
        headers,
        signal: opts.signal,
        onUploadProgress: opts.onProgress,
      });
      return data;
    } catch (err) {
      const wait = busyRetryDelay(err);
      if (wait === null || attempt >= BUSY_RETRIES) throw err;
      opts.onBusy?.(wait);
      await delay(wait, opts.signal);
      if (!current()) throw new ApiError('canceled', 'ERR_CANCELED');
    }
  }
}

/** Saves sent again after a 503 before the refusal reaches the person. */
const BUSY_RETRIES = 3;
const BUSY_WAIT_MAX_MS = 15_000;

/**
 * How long to wait before sending a save again, for a server that answered
 * 503 while it holds other uploads (`Retry-After`, seconds); null for any
 * other failure, which a retry would not change.
 */
export function busyRetryDelay(err: unknown): number | null {
  if (apiErrorStatus(err) !== 503) return null;
  const seconds = err instanceof ApiError ? err.retryAfter : null;
  return Math.min(BUSY_WAIT_MAX_MS, seconds && seconds > 0 ? seconds * 1000 : 2000);
}

export async function makeFolder(space: string, path: string): Promise<DriveEntry> {
  const { data } = await api.post<DriveEntry>(at(space, 'folders'), { path });
  return data;
}

/**
 * Moves or renames an entry; `to` is its full new path. A move to another
 * space (`toSpace`) lands a copy there and puts the original in this
 * space's trash. It has a route of its own: a server without it refuses,
 * where `move` would ignore the space and rename in place.
 */
export async function moveEntry(space: string, from: string, to: string, opts: { toSpace?: string } = {}): Promise<DriveEntry> {
  const { data } = opts.toSpace
    ? await api.post<DriveEntry>(at(space, 'move-between'), { from, to, to_space: opts.toSpace })
    : await api.post<DriveEntry>(at(space, 'move'), { from, to });
  return data;
}

/** Copies an entry, and all under a folder, to the full path `to`; `keepBoth` lands it beside a taken name as `name (2)`. */
export async function copyEntry(space: string, from: string, to: string, opts: { toSpace?: string; keepBoth?: boolean } = {}): Promise<DriveEntry> {
  const { data } = await api.post<DriveEntry>(at(space, 'copy'), {
    from,
    to,
    ...(opts.toSpace ? { to_space: opts.toSpace } : {}),
    ...(opts.keepBoth ? { keep_both: true } : {}),
  });
  return data;
}

export async function trashEntry(space: string, path: string): Promise<string> {
  const { data } = await api.post<{ trash_id: string }>(at(space, 'trash'), { path });
  return data.trash_id;
}

/** The newest `limit` trash items (the API pages by limit only, at most 1000). */
export async function listTrash(space: string, limit: number): Promise<DriveTrashPage> {
  const { data } = await api.get<DriveTrashPage>(at(space, 'trash'), { params: { limit } });
  return data;
}

export async function restoreTrash(space: string, trashId: string): Promise<DriveEntry[]> {
  const { data } = await api.post<{ entries: DriveEntry[] }>(at(space, 'trash/restore'), { trash_id: trashId });
  return data.entries;
}

/** Delete one trashed item for good, or with no id empty the trash. */
export async function purgeTrash(space: string, trashId?: string): Promise<number> {
  const { data } = await api.delete<{ purged: number }>(at(space, 'trash'), {
    params: trashId ? { trash_id: trashId } : undefined,
  });
  return data.purged;
}

export async function listVersions(space: string, entryId: string): Promise<DriveVersions> {
  const { data } = await api.get<DriveVersions>(at(space, 'versions'), { params: { id: entryId } });
  return { ...data, too_large_for_history: !!data.too_large_for_history };
}

/**
 * Drops a file's old versions, never the current one; answers how many went
 * and the bytes that freed. It is bound to what the person was shown: only
 * versions below that head go, so one saved since stays, and the server
 * refuses it `changed` once the pinned final it named has moved.
 */
export async function clearHistory(space: string, entryId: string, shown: DriveClearShown): Promise<{ dropped: number; freed_bytes: number }> {
  const body = { id: entryId, final_seq: shown.final, ...(shown.head === null ? {} : { before: shown.head }) };
  const { data } = await api.post<{ dropped: number; freed_bytes: number }>(at(space, 'versions/clear'), body);
  return data;
}

export async function restoreVersion(space: string, entryId: string, seq: number): Promise<DriveEntry> {
  const { data } = await api.post<DriveEntry>(at(space, 'versions/restore'), { id: entryId, seq });
  return data;
}

/**
 * A change to a file's memo mark. Only the fields given change: `status:
 * null` clears the status, and a field left out keeps what it was.
 */
export interface MemoChange {
  memo?: boolean;
  status?: DriveMemoStatus | null;
  tickers?: string[];
  note?: string | null;
  /** The head's sha256 as the caller saw it: a status change is refused `changed` once the head moved. */
  ifMatch?: string | null;
}

export async function setMemo(space: string, entryId: string, change: MemoChange): Promise<DriveEntry> {
  const body: Record<string, unknown> = { id: entryId };
  if (change.memo !== undefined) body.memo = change.memo;
  if (change.status !== undefined) body.status = change.status;
  if (change.tickers !== undefined) body.tickers = change.tickers;
  if (change.note) body.note = change.note;
  if (change.ifMatch) body.if_match = change.ifMatch;
  const { data } = await api.post<DriveEntry>(at(space, 'memo'), body);
  return data;
}

/** Every memo in the space, across folders; `cursor` is the `next` of the page before. */
export async function listMemos(space: string, query: DriveMemoQuery, cursor?: string | null, limit = 100): Promise<DriveMemoPage> {
  const params: Record<string, string | number> = { sort: query.sort, order: query.order, limit };
  if (query.status) params.status = query.status;
  if (query.ticker) params.ticker = query.ticker;
  if (cursor) params.cursor = cursor;
  const { data } = await api.get<DriveMemoPage>(at(space, 'memos'), { params });
  return data;
}

/** An event as the wire carries it: every kind's fields, null where they do not apply. */
interface WireRecordEvent {
  type: 'event';
  id: number;
  kind: DriveRecordEvent['kind'];
  created_at: string;
  actor: DriveRecordEvent['actor'];
  note: string | null;
  status_before: DriveMemoStatus | null;
  status_after: DriveMemoStatus | null;
  tickers_before: string[] | null;
  tickers_after: string[] | null;
  final_seq: number | null;
  cleared: number | null;
}

/** A record event with the fields of its own kind only. */
function recordEvent(w: WireRecordEvent): DriveRecordEvent {
  const base = { type: 'event' as const, id: w.id, created_at: w.created_at, actor: w.actor, note: w.note };
  switch (w.kind) {
    case 'clear':
      return { ...base, kind: 'clear', cleared: w.cleared ?? 0 };
    case 'update':
      return {
        ...base,
        kind: 'update',
        status_before: w.status_before,
        status_after: w.status_after,
        tickers_before: w.tickers_before ?? [],
        tickers_after: w.tickers_after ?? [],
        final_seq: w.final_seq,
      };
    case 'mark':
      return { ...base, kind: 'mark', status_after: w.status_after, tickers_after: w.tickers_after ?? [], final_seq: w.final_seq };
    case 'unmark':
      return { ...base, kind: 'unmark' };
  }
}

/** A file's record, newest first: versions and changes to its memo mark. */
export async function getRecord(space: string, entryId: string, before?: string | null, limit = 50): Promise<DriveRecordPage> {
  const params: Record<string, string | number> = { id: entryId, limit };
  if (before) params.before = before;
  const { data } = await api.get<{ items: (DriveRecordVersion | WireRecordEvent)[]; next: string | null; counting?: boolean }>(at(space, 'record'), { params });
  return { ...data, items: data.items.map((item) => (item.type === 'version' ? item : recordEvent(item))) };
}

/** One version's text: a text file's own, or what was read out of a PDF or Word file. */
export async function getVersionText(space: string, entryId: string, seq: number): Promise<DriveVersionText> {
  const { data } = await api.get<DriveVersionText>(at(space, 'text'), { params: { id: entryId, seq } });
  return data;
}

/** Which version wrote each line of a memo's current text. */
export async function getAttribution(space: string, entryId: string): Promise<DriveAttribution> {
  const { data } = await api.get<DriveAttribution>(at(space, 'attribution'), { params: { id: entryId } });
  return data;
}

/** Puts the file back as it was before its last save, as a new version; refused if the head is no longer `ifMatch`. */
export async function undoSave(space: string, entryId: string, ifMatch: string | null): Promise<DriveEntry> {
  const body: Record<string, unknown> = { id: entryId };
  if (ifMatch) body.if_match = ifMatch;
  const { data } = await api.post<DriveEntry>(at(space, 'undo'), body);
  return data;
}

/** Says why a version was made, where its maker had not. */
export async function explainVersion(space: string, entryId: string, seq: number, note: string): Promise<DriveVersion> {
  const { data } = await api.post<DriveVersion>(at(space, 'versions/note'), { id: entryId, seq, note });
  return data;
}

/**
 * Past `limit` changed entries the answer is `resync`: read everything again.
 * Bounded in time, since a poll whose answer never comes (a server restarting
 * mid-request) would otherwise hold the feed for good.
 */
export async function getChanges(space: string, since: number, limit = 1000): Promise<DriveChanges> {
  const { data } = await api.get<DriveChanges>(at(space, 'changes'), { params: { since, limit }, timeout: 15_000 });
  return data;
}

/**
 * Save a file (or one version of it) to the person's machine under its own
 * name. A file the store holds downloads from its signed address, so the
 * browser streams it to disk, however large, and the store names it; one the
 * server holds (no object storage, so small) comes through the API, which
 * needs the page's credentials.
 */
export async function downloadFile(space: string, entry: DriveEntry, seq?: number | null): Promise<void> {
  const link = await getContentLink(space, entry.id, seq);
  if (link.signed) {
    clickDownload(link.url, entry.name);
    return;
  }
  const res = await api.get<Blob>(contentUrl(space), {
    params: { ...contentParams(entry.id, seq), download: true },
    responseType: 'blob',
  });
  // Revoked after the click has handed the URL to the download.
  downloadBlob(res.data, entry.name, 1000);
}
