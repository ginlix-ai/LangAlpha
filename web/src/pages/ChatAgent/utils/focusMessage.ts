import { focusWithoutRing } from '@/lib/inputModality';

/** Whether focus is in a field holding text the reader may be writing: not one
 *  in a dialog on its way out, as the palette's is when a hit lands at once. */
function isWriting(): boolean {
  const el = document.activeElement;
  if (el?.closest('[role="dialog"][data-state="closed"]')) return false;
  if (el instanceof HTMLTextAreaElement || el instanceof HTMLInputElement) return el.value !== '';
  return el instanceof HTMLElement && el.isContentEditable && !!el.textContent?.trim();
}

/**
 * Focus on a message a jump landed on, so a screen reader and the keyboard
 * carry on from there. A message is no tab stop, and draws no ring: it holds
 * focus only to be read from.
 */
export function focusMessage(el: HTMLElement) {
  if (!el.hasAttribute('tabindex')) {
    el.tabIndex = -1;
    el.style.outline = 'none';
  }
  focusWithoutRing(el, { preventScroll: true });
}

/** The same as a jump lands, unless the reader has started to write meanwhile. */
export function focusLandedMessage(el: HTMLElement) {
  if (!isWriting()) focusMessage(el);
}
