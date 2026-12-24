/**
 * Reading a group chat post's file for its tab, as the Drive reads its files:
 * the name picks the viewer (`readFileBody`), and the bytes come through the
 * post (`readPostFileBytes`). A file past what a viewer
 * holds whole, or bytes that are not the text their name says, open as a
 * download card instead.
 */
import { queryOptions, type QueryClient } from '@tanstack/react-query';
import { getPostFilePage } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { classifyUploadError } from '@/lib/partUpload';
import { queryKeys } from '@/lib/queryKeys';
import { getFileExtension } from '../filePanel/fileMeta';
import { bodyMode, readFileBody, type BodyMode, type FileBody, type FileReaders } from '../filePanel/fileBody';
import { LIVE } from '../../utils/api/readFrom';
import { readPostFileBytes, type PostFileRef } from '../threadPosts/postFileLinks';

/** Past this a viewer would hold the whole file in the tab, as in the Drive. */
const POST_FILE_PREVIEW_MAX_BYTES = 32 * 1024 * 1024;

const essence = (type: string) => type.split(';', 1)[0].trim().toLowerCase();
const TEXT_TYPES = /^(text\/|application\/(json|ld\+json|x-ndjson|xml|javascript|x-javascript|ecmascript|x-yaml|yaml|toml|x-toml|csv|sql|x-sh|x-python|graphql)$)/;
/** Types that say nothing of the bytes: the name decides, and the bytes must be UTF-8. */
const UNSAID_TYPES = new Set(['', 'application/octet-stream', 'binary/octet-stream']);

/**
 * How the tab reads the file. Text by its name must also be text by its
 * type, where the type says: a binary file under a text name is a download.
 */
export function postFileMode(file: PostFileRef['file']): BodyMode {
  if (file.size > POST_FILE_PREVIEW_MAX_BYTES) return 'none';
  const mode = bodyMode(file.name);
  if (mode !== 'text' && mode !== 'html') return mode;
  const type = essence(file.mime_type);
  return UNSAID_TYPES.has(type) || TEXT_TYPES.test(type) ? mode : 'none';
}

/** Why a file shows the download card in place of a viewer. */
export function postFileNoneCategory(file: PostFileRef['file']): 'too_large' | 'binary_file' {
  return file.size > POST_FILE_PREVIEW_MAX_BYTES ? 'too_large' : 'binary_file';
}

/** Bytes named as text that are not UTF-8. */
class NotText extends Error {}

function decode(buffer: ArrayBuffer, strict: boolean): string {
  try {
    return new TextDecoder('utf-8', { fatal: strict }).decode(buffer);
  } catch {
    throw new NotText();
  }
}

function postFileReaders(qc: QueryClient, ref: PostFileRef): FileReaders {
  // A type that names text promises it; one that says nothing is held to UTF-8.
  const strict = UNSAID_TYPES.has(essence(ref.file.mime_type));
  const bytes = () => readPostFileBytes(qc, ref);
  const text = async () => ({ content: decode(await bytes(), strict), from: LIVE });
  return {
    readText: text,
    readFull: text,
    readBytes: async () => ({ buffer: await bytes(), from: LIVE }),
  };
}

const NONE: FileBody = { mode: 'none', mime: null, content: null, buffer: null, truncated: false, from: LIVE };

export function postFileBodyQuery(qc: QueryClient, ref: PostFileRef) {
  const { threadId, postId, file } = ref;
  const mode = postFileMode(file);
  return queryOptions({
    // A post's file never changes; how its name reads it is part of the key.
    queryKey: queryKeys.threadPostFiles.body(threadId, postId, file.file_id, `${mode}:${getFileExtension(file.name)}`),
    queryFn: async (): Promise<FileBody> => {
      if (mode === 'none') return NONE;
      try {
        return await readFileBody(postFileReaders(qc, ref), file.name);
      } catch (err) {
        if (err instanceof NotText) return NONE;
        throw err;
      }
    },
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
