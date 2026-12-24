/**
 * Reading a group chat post's files. Each file is read through a short-lived
 * link the server signs for it, asked for when it is needed (a thumbnail, a
 * file in view or about to be pressed) and kept a little less than its life.
 * A link with no URL means the server holds the bytes itself: they are read
 * from `/content` as a blob, and shown or opened through an inert object URL
 * (`lib/inertUrl`), so no file ever runs as a page on the app's origin.
 *
 * Opening happens in the press itself, where a popup blocker and Safari allow
 * a new tab: from the link already read when it is fresh, else after reading
 * it, falling back to a download when the tab is refused.
 */
import { queryOptions, type QueryClient } from '@tanstack/react-query';
import type { TFunction } from 'i18next';
import { getPostFileContent, getPostFileLink } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { formatUnitList } from '@/lib/format';
import { clickDownload, downloadBlob, inertObjectUrl } from '@/lib/inertUrl';
import { queryKeys } from '@/lib/queryKeys';
import type { ThreadPostFile, ThreadPostFileLink } from '@/types/bots';
import { isImageFile } from '../../utils/fileUpload';

/** A link is read again this long before it expires. */
const MARGIN_MS = 60_000;
/** A link that names no expiry is kept this long. */
const UNDATED_MS = 4 * 60_000;
/** How long a tab opened on an object URL has to read it before it goes. */
const OPENED_URL_MS = 60_000;

/** One file of one post, and the copy of it this browser still holds (a send from here). */
export interface PostFileRef {
  threadId: string;
  postId: string;
  file: ThreadPostFile;
  local?: File | null;
}

/** How long a link stays good to use, from now. Bytes the server serves
 *  itself have no link to expire. */
export function linkFreshFor(link: ThreadPostFileLink | undefined): number {
  if (!link) return 0;
  if (!link.url) return Infinity;
  const at = link.expires_at ? Date.parse(link.expires_at) : NaN;
  if (!Number.isFinite(at)) return UNDATED_MS;
  return Math.max(0, at - Date.now() - MARGIN_MS);
}

export function postFileLinkQuery({ threadId, postId, file }: PostFileRef, download: boolean) {
  return queryOptions({
    queryKey: queryKeys.threadPostFiles.link(threadId, postId, file.file_id, download),
    queryFn: ({ signal }) => getPostFileLink(threadId, postId, file.file_id, { download, signal }),
    staleTime: (query) => linkFreshFor(query.state.data),
    gcTime: 5 * 60_000,
    retry: retryUnlessClientError,
  });
}

/** The bytes, for a viewer or a link with no URL. A post's file never changes. */
export function postFileContentQuery({ threadId, postId, file }: PostFileRef) {
  return queryOptions({
    queryKey: queryKeys.threadPostFiles.content(threadId, postId, file.file_id),
    queryFn: ({ signal }) => getPostFileContent(threadId, postId, file.file_id, signal),
    staleTime: Infinity,
    // Held only while something shows it, and a minute after.
    gcTime: 60_000,
    retry: retryUnlessClientError,
  });
}

const essence = (type: string) => type.split(';', 1)[0].trim().toLowerCase();

/** Drawn as a thumbnail that opens in the lightbox. An SVG is a file like any
 *  other here: it is a document a browser would run. */
export function isPostImage(file: ThreadPostFile): boolean {
  const type = essence(file.mime_type);
  if (type === 'image/svg+xml' || /\.svg$/i.test(file.name)) return false;
  return isImageFile({ type, name: file.name });
}

const TAB_TYPES = new Set(['application/pdf', 'text/plain', 'image/png', 'image/jpeg', 'image/gif', 'image/webp', 'image/avif', 'image/bmp']);

/** A type a browser shows in a tab without running anything; every other file is saved. */
export function opensInTab(file: ThreadPostFile): boolean {
  const type = essence(file.mime_type);
  return TAB_TYPES.has(type) || type.startsWith('audio/') || type.startsWith('video/');
}

/** A link the cache holds that is still good to use. */
function freshLink(qc: QueryClient, ref: PostFileRef, download: boolean): ThreadPostFileLink | null {
  const key = postFileLinkQuery(ref, download).queryKey;
  const state = qc.getQueryState(key);
  const link = qc.getQueryData(key);
  if (!link || !state) return null;
  // A URL past its margin is no use; an answer of no URL stands.
  return !link.url || linkFreshFor(link) > 0 ? link : null;
}

/** A new tab on `url`, cut off from this page. False where the browser refused it. */
function openTab(url: string): boolean {
  const win = window.open(url, '_blank');
  if (!win) return false;
  try {
    win.opener = null;
  } catch {
    // A tab already on another origin is not this page's to touch.
  }
  return true;
}

function openBlob(blob: Blob, name: string, inTab: boolean): void {
  if (inTab) {
    const url = inertObjectUrl(blob);
    if (openTab(url)) {
      setTimeout(() => URL.revokeObjectURL(url), OPENED_URL_MS);
      return;
    }
    URL.revokeObjectURL(url);
  }
  downloadBlob(blob, name);
}

/** Reads ahead what a press would need, so the press opens at once. */
export function prefetchPostFile(qc: QueryClient, ref: PostFileRef, { bytes = false }: { bytes?: boolean } = {}): void {
  if (ref.local) return;
  const inTab = opensInTab(ref.file);
  void qc.prefetchQuery(postFileLinkQuery(ref, !inTab)).then(() => {
    const link = qc.getQueryData(postFileLinkQuery(ref, !inTab).queryKey);
    if (bytes && link && !link.url) void qc.prefetchQuery(postFileContentQuery(ref));
  });
}

/**
 * Opens the file in a new tab where a browser shows it, else saves it.
 * Resolves once done; rejects where the file could not be read.
 */
export async function openPostFile(qc: QueryClient, ref: PostFileRef): Promise<void> {
  const { file, local } = ref;
  const inTab = opensInTab(file);
  if (local) return openBlob(local, file.name, inTab);
  const download = !inTab;

  // In the press: everything needed is already here.
  const link = freshLink(qc, ref, download);
  if (link?.url) {
    if (download) clickDownload(link.url, file.name);
    else if (!openTab(link.url)) await saveRemote(qc, ref);
    return;
  }
  if (link) {
    const held = qc.getQueryData(postFileContentQuery(ref).queryKey);
    return openBlob(held ?? await qc.fetchQuery(postFileContentQuery(ref)), file.name, inTab);
  }

  // After a read: a tab may be refused now, and the file is saved instead.
  const read = await qc.fetchQuery(postFileLinkQuery(ref, download));
  if (!read.url) return openBlob(await qc.fetchQuery(postFileContentQuery(ref)), file.name, inTab);
  if (download) clickDownload(read.url, file.name);
  else if (!openTab(read.url)) await saveRemote(qc, ref);
}

/** Saves the file, by this browser's copy or its download link, never opening it. */
export async function downloadPostFile(qc: QueryClient, ref: PostFileRef): Promise<void> {
  if (ref.local) return downloadBlob(ref.local, ref.file.name);
  return saveRemote(qc, ref);
}

/**
 * The file's bytes, for a viewer in the app: this browser's copy, or the
 * server's `/content`, which serves them wherever they are held. Never the
 * signed link: it is on the store's origin, which this page may not read.
 */
export async function readPostFileBytes(qc: QueryClient, ref: PostFileRef): Promise<ArrayBuffer> {
  const blob = ref.local ?? await qc.fetchQuery(postFileContentQuery(ref));
  return blob.arrayBuffer();
}

/** Saves the file through its download link, which names it as an attachment. */
async function saveRemote(qc: QueryClient, ref: PostFileRef): Promise<void> {
  const link = freshLink(qc, ref, true) ?? await qc.fetchQuery(postFileLinkQuery(ref, true));
  if (link.url) clickDownload(link.url, ref.file.name);
  else downloadBlob(await qc.fetchQuery(postFileContentQuery(ref)), ref.file.name);
}

/** How a message of files alone reads where only a line fits (a quote, the
 *  list's row, what a screen reader hears): its files' names, and how many
 *  more there are than `names` holds. */
export function fileNamesLine(names: readonly string[], total: number, t: TFunction, locale: string): string {
  const listed = formatUnitList(names, locale);
  const extra = total - names.length;
  return extra > 0 ? t('bots:postFiles.namesMore', { names: listed, extra, total }) : listed;
}
