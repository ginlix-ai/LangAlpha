import { useCallback, useEffect, useRef, type RefObject } from 'react';
import { onKeyboardFit, roomAboveKeyboard } from '@/lib/visualViewport';

/** Autosize cap for the composer textarea; past this the box scrolls. */
const MAX_TEXTAREA_HEIGHT = 200;

/** What the textarea keeps, two lines of the phone's text, however little room the keyboard leaves. */
const MIN_TEXTAREA_HEIGHT_OVER_KEYBOARD = 52;

/**
 * The composer's text box sized to what it holds, and to the room an
 * on-screen keyboard leaves, with the token layer drawn over it kept to the
 * same box. Returns the layer's ref.
 */
export function useTextareaFit({ textareaRef, chatContainerRef, chatContainer, message, chipCount, tokenCount }: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  chatContainerRef: RefObject<HTMLDivElement | null>;
  /** The box, as state: its observer starts once it is there. */
  chatContainer: HTMLDivElement | null;
  message: string;
  chipCount: number;
  tokenCount: number;
}) {
  const tokenLayerRef = useRef<HTMLDivElement>(null);
  const sizeTokenLayer = useCallback(() => {
    if (!textareaRef.current || !tokenLayerRef.current) return;
    tokenLayerRef.current.style.width = `${textareaRef.current.clientWidth}px`;
    tokenLayerRef.current.style.height = `${textareaRef.current.clientHeight}px`;
    tokenLayerRef.current.scrollTop = textareaRef.current.scrollTop;
  }, [textareaRef]);

  // Auto-resize textarea; past the cap the box scrolls (overflow-y-auto). A
  // chip beside it changes its width, and so where the text wraps, and the
  // layer has to wrap with it, a scrollbar taken out of the width included.
  const fitTextarea = useCallback(() => {
    if (textareaRef.current) {
      textareaRef.current.style.height = 'auto';
      // Rounded up: `scrollHeight` rounds a fractional line height down as often as
      // not, and what fits exactly then comes up short and shows a scrollbar.
      textareaRef.current.style.height = Math.min(textareaRef.current.scrollHeight + 1, MAX_TEXTAREA_HEIGHT) + 'px';
      sizeTokenLayer();
    }
  }, [sizeTokenLayer, textareaRef]);
  useEffect(fitTextarea, [fitTextarea, message, chipCount, tokenCount]);
  // A narrower window wraps the text too. Fitted a frame on, since the fit itself
  // resizes what is being observed.
  useEffect(() => {
    const textarea = textareaRef.current;
    if (!textarea) return;
    let width = textarea.clientWidth;
    let frame = 0;
    const observer = new ResizeObserver(() => {
      if (textarea.clientWidth === width) return;
      width = textarea.clientWidth;
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(fitTextarea);
    });
    observer.observe(textarea);
    return () => {
      observer.disconnect();
      cancelAnimationFrame(frame);
    };
  }, [fitTextarea, textareaRef]);

  // A composer in a scrolling route grows downward, so with a keyboard up the
  // text gives up what would push the send row under it. A limit apart from the
  // height above, measured from the box as it stands: nothing collapses, so the
  // text keeps its scroll, and a composer hidden with its cached thread keeps its size.
  const fitToKeyboard = useCallback(() => {
    const textarea = textareaRef.current;
    const box = chatContainerRef.current;
    if (!textarea || !box) return;
    const active = document.activeElement;
    // Its picker is anchored to the box as it stands.
    if (active?.closest('[data-composer-panel]')) return;
    const room = active === textarea ? roomAboveKeyboard(box) : null;
    if (room === null) {
      textarea.style.maxHeight = '';
      sizeTokenLayer();
      return;
    }
    const shownBefore = textarea.clientHeight;
    // Not `offsetHeight`: rounded, the limit never settles and the observer below
    // refits it every frame.
    textarea.style.maxHeight = Math.max(textarea.getBoundingClientRect().height + room, MIN_TEXTAREA_HEIGHT_OVER_KEYBOARD) + 'px';
    // The box gives up its foot, and a caret at the end of the text is there.
    if (textarea.clientHeight < shownBefore && textarea.selectionEnd === textarea.value.length) {
      textarea.scrollTop = textarea.scrollHeight;
    }
    sizeTokenLayer();
    if ((roomAboveKeyboard(box) ?? 0) < 0) box.scrollIntoView({ block: 'nearest' });
  }, [sizeTokenLayer, textareaRef, chatContainerRef]);

  useEffect(fitToKeyboard, [message, fitToKeyboard]);
  useEffect(() => {
    if (!chatContainer) return;
    // Whatever else sizes the box: a pill, an attachment leaving, a deck folding,
    // with or without motion. A frame later, since changing the box inside its
    // own callback is a ResizeObserver loop error.
    let frame = 0;
    const observer = new ResizeObserver(() => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(fitToKeyboard);
    });
    observer.observe(chatContainer);
    const stopListening = onKeyboardFit(fitToKeyboard);
    return () => {
      observer.disconnect();
      cancelAnimationFrame(frame);
      stopListening();
    };
  }, [chatContainer, fitToKeyboard]);

  return { tokenLayerRef };
}
