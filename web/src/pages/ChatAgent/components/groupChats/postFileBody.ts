/**
 * Reading a group chat post's file for its tab, as the Drive reads its files:
 * the name picks the viewer (`readHeldFile`), and the bytes come through the
 * post (`readPostFileBytes`).
 */
import { queryOptions, type QueryClient } from '@tanstack/react-query';
import { getPostFilePage } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { classifyUploadError } from '@/lib/partUpload';
import { queryKeys } from '@/lib/queryKeys';
import { getFileExtension } from '../filePanel/fileMeta';
import { heldFileMode, readHeldFile } from '../filePanel/heldFile';
import { readPostFileBytes, type PostFileRef } from '../threadPosts/postFileLinks';

export function postFileBodyQuery(qc: QueryClient, ref: PostFileRef) {
  const { threadId, postId, file } = ref;
  return queryOptions({
    // A post's file never changes; how its name reads it is part of the key.
    queryKey: queryKeys.threadPostFiles.body(threadId, postId, file.file_id, `${heldFileMode(file)}:${getFileExtension(file.name)}`),
    queryFn: () => readHeldFile(file, () => readPostFileBytes(qc, ref)),
    staleTime: Infinity,
    gcTime: 5 * 60_000,
    // An ArrayBuffer is kept whole, never merged.
    structuralSharing: false,
    retry: retryUnlessClientError,
  });
}

/**
 * An HTML file's text with the page bridge in its head, served inert: what
 * its frame draws, with the comment layer over it where `inject` is
 * `comments`. A server that does not serve it leaves the frame to the file's
 * own text, with no bridge.
 */
export function postFilePageQuery({ threadId, postId, file }: PostFileRef, inject: 'comments' | 'view') {
  return queryOptions({
    queryKey: queryKeys.threadPostFiles.page(threadId, postId, file.file_id, inject),
    queryFn: ({ signal }) => getPostFilePage(threadId, postId, file.file_id, { inject, signal }),
    staleTime: Infinity,
    gcTime: 5 * 60_000,
    retry: false,
  });
}

/**
 * Why a save failed, in the words the panel's upload uses for the same
 * refusal: the computer's when it did not answer, the server's own sentence
 * for a workspace that is not running (its 409), and nothing for the rest.
 */
export function saveFailure(err: unknown, describeAway: ((err: unknown) => string | null) | null): string | null {
  const away = describeAway?.(err);
  if (away) return away;
  const failure = classifyUploadError(err);
  return failure.kind === 'refused' && failure.message ? failure.message : null;
}
