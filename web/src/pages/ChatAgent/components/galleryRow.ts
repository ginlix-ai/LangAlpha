import './galleryRow.css';

/**
 * A row of the workspace page's lists, its group chats and its tasks. What is
 * in it keeps to the page's left and right edges, under the section's title
 * and its buttons; only the fill under the pointer runs past them.
 */
export const GALLERY_ROW = 'gallery-row group relative -mx-3 flex cursor-pointer items-center gap-3 rounded-lg px-3 py-3 transition-colors hover:bg-foreground/5';

/**
 * The row's buttons, which come in over its end under the pointer or keyboard
 * focus (galleryRow.css), so nothing in the row moves or is cut short for
 * them. They stay focusable, which `hidden` would not.
 */
export const GALLERY_ROW_ACTIONS = 'gallery-row-actions items-center gap-1';
