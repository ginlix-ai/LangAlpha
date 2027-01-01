/**
 * Reading a file that never changes and is held whole apart from any
 * workspace: one on a group chat's post, or the copy an order keeps. Its name
 * picks the viewer, as the Drive's do. A file past what a viewer holds whole,
 * or bytes that are not the text their name says, open as a download card
 * instead.
 */
import { LIVE } from '../../utils/api/readFrom';
import { bodyMode, readFileBody, type BodyMode, type FileBody } from './fileBody';

export interface HeldFile {
  name: string;
  size: number;
  mime_type: string;
}

/** Past this a viewer would hold the whole file in the tab, as in the Drive. */
const PREVIEW_MAX_BYTES = 32 * 1024 * 1024;

const essence = (type: string) => type.split(';', 1)[0].trim().toLowerCase();
const TEXT_TYPES = /^(text\/|application\/(json|ld\+json|x-ndjson|xml|javascript|x-javascript|ecmascript|x-yaml|yaml|toml|x-toml|csv|sql|x-sh|x-python|graphql)$)/;
/** Types that say nothing of the bytes: the name decides, and the bytes must be UTF-8. */
const UNSAID_TYPES = new Set(['', 'application/octet-stream', 'binary/octet-stream']);

/**
 * How a viewer reads the file. Text by its name must also be text by its
 * type, where the type says: a binary file under a text name is a download.
 */
export function heldFileMode(file: HeldFile): BodyMode {
  if (file.size > PREVIEW_MAX_BYTES) return 'none';
  const mode = bodyMode(file.name);
  if (mode !== 'text' && mode !== 'html') return mode;
  const type = essence(file.mime_type);
  return UNSAID_TYPES.has(type) || TEXT_TYPES.test(type) ? mode : 'none';
}

/** Why a file shows the download card in place of a viewer. */
export function heldFileNoneCategory(file: HeldFile): 'too_large' | 'binary_file' {
  return file.size > PREVIEW_MAX_BYTES ? 'too_large' : 'binary_file';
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

const NONE: FileBody = { mode: 'none', mime: null, content: null, buffer: null, truncated: false, from: LIVE };

/** The file as its viewer wants it, from its `bytes`. */
export async function readHeldFile(file: HeldFile, bytes: () => Promise<ArrayBuffer>): Promise<FileBody> {
  if (heldFileMode(file) === 'none') return NONE;
  // A type that names text promises it; one that says nothing is held to UTF-8.
  const strict = UNSAID_TYPES.has(essence(file.mime_type));
  const text = async () => ({ content: decode(await bytes(), strict), from: LIVE });
  try {
    return await readFileBody(
      { readText: text, readFull: text, readBytes: async () => ({ buffer: await bytes(), from: LIVE }) },
      file.name,
    );
  } catch (err) {
    if (err instanceof NotText) return NONE;
    throw err;
  }
}
