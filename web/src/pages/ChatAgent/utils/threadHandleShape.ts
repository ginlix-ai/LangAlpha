/**
 * The shape of a thread's handle (`nvda-margins-4821`), apart from the pass
 * that finds handles in rendered text (threadHandles.ts), so the app shell
 * can tell a handle in a route from an id without carrying that pass.
 */

// A part of the words holds a letter (the server drops a part of digits
// alone), so `2024-2025` is no handle; the number is four digits, or five or
// six once a handle's words are crowded. Each part is bounded to the words'
// 24 characters, so a long run of letters costs one short look.
const PART = '[0-9]{0,23}[a-z][a-z0-9]{0,23}';
export const HANDLE_WORDS = `${PART}(?:-${PART}){0,2}-\\d{4,6}`;

/** The whole of a string is a handle, in any case: the server resolves one
 *  case-insensitively, and a person may type it so. */
const WHOLE = new RegExp(`^${HANDLE_WORDS}$`, 'i');

export function isThreadHandle(text: string): boolean {
  return WHOLE.test(text);
}

/** The form a handle is looked up by. */
export function threadHandleKey(handle: string): string {
  return handle.trim().toLowerCase();
}
