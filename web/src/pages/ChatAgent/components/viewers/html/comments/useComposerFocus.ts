import { useEffect, useRef } from 'react';
import type { ComposerMode } from './CommentComposer';

/**
 * The focus a composer's field keeps as the box around it changes: the
 * caret at the end of words carried in, the field again after a part is
 * added or dropped, and after the question about leaving goes. Shared by
 * every composer a store brings (`CommentCalls.Composer`).
 */
export function useComposerFocus({ mode, rootRef, fieldRef }: {
  mode: ComposerMode;
  rootRef: React.RefObject<HTMLElement | null>;
  fieldRef: React.RefObject<HTMLTextAreaElement | null>;
}): void {
  const drafting = mode.kind === 'reply' ? null : mode;
  const over = mode.kind === 'over' ? mode : null;
  const autoFocus = drafting?.takesFocus ?? false;
  const confirmDiscard = drafting?.confirmDiscard ?? false;

  // Words carried in from another box (a new spot picked, or the list a
  // version change sent the draft to) are written on from their end; a field
  // focused on mount puts the caret at the start.
  useEffect(() => {
    const field = fieldRef.current;
    if (!autoFocus || !field || document.activeElement !== field) return;
    field.setSelectionRange(field.value.length, field.value.length);
  }, [autoFocus, fieldRef]);

  // A part added or dropped is a press on the page or on a chip, which takes
  // the focus from the words; it comes back so typing goes on. Not on a touch
  // screen, where it would raise the keyboard over the page being picked on.
  const partsKey = over ? [over.head, ...(over.parts?.labels ?? [])].join('\n') : null;
  const partsSeen = useRef(partsKey);
  useEffect(() => {
    if (partsSeen.current === partsKey) return;
    partsSeen.current = partsKey;
    const active = document.activeElement;
    const left = !active || active === document.body || active instanceof HTMLIFrameElement;
    if (left && !window.matchMedia?.('(pointer: coarse)').matches) fieldRef.current?.focus({ preventScroll: true });
  }, [partsKey, fieldRef]);

  // The question going (Esc, or writing on) takes its buttons with it: the
  // focus they held, or the ×'s, comes back to the words rather than the page.
  const asked = useRef(confirmDiscard);
  useEffect(() => {
    const was = asked.current;
    asked.current = confirmDiscard;
    if (!was || confirmDiscard) return;
    const active = document.activeElement;
    if (active === document.body || (active && active !== fieldRef.current && rootRef.current?.contains(active))) {
      fieldRef.current?.focus({ preventScroll: true });
    }
  }, [confirmDiscard, fieldRef, rootRef]);
}
