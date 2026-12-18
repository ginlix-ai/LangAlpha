/** Where a group chat list's posts sit in the page, for the actions over them. */

/** What counts as the post's bubble: a tap there shows the bar. */
export const POST_BODY = '.pf-bubble, .bot-bubble, [data-post-body]';
/** A post's files, which a tap on between them shows the bar from too. */
export const POST_FILES = '[data-post-files]';
/** The line over a message about a place in a file, which names the file. */
export const POST_ABOUT = '[data-post-about]';
export const CONTROL = 'a, button, input, textarea, select, [role="button"], [contenteditable="true"]';

/** The post's own row in the list, keyed. */
export const rowOf = (node: Node | null): HTMLElement | null =>
  (node instanceof Element ? node : node?.parentElement ?? null)?.closest<HTMLElement>('[data-post-row]') ?? null;
