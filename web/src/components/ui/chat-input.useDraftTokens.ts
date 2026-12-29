import { useCallback, useLayoutEffect, useMemo, useRef, type ChangeEvent, type ClipboardEvent, type Dispatch, type KeyboardEvent, type RefObject, type SetStateAction, type SyntheticEvent } from 'react';
import { flushSync } from 'react-dom';
import { focusWithoutRing } from '@/lib/inputModality';
import { copyDraft, pastedDraft } from './chat-input.clipboard';
import { sameMention } from './chat-input.helpers';
import { heldInDraft, keepTokensWhole, quoteToken, readGivenBack, tokenAround, tokenMentions, tokensByPlace, tokensOf, withAdded, wordTokenPattern } from './chat-input.draftTokens';
import type { MentionedFile, QuoteContext } from './chat-input.types';
import type { MentionsMachine } from './chat-input.useMentions';

/**
 * What keeps a token whole in a field: the caret and the ends of a selection step
 * across it, a delete takes all of it, and a copy carries what it stands for to
 * the field it is pasted in. `wordTokens` are a `/skill` or `@file`,
 * which go whole too but only count as words of their own.
 */
export function useWholeTokens({ textareaRef, text, setText, mentions, wordTokens = [] }: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  text: string;
  /** `pasted` are the mentions `next` holds beside those it had. */
  setText: (next: string, pasted?: readonly MentionedFile[]) => void;
  /** Those `text` holds, and those it held before an edit an undo would take back. */
  mentions: readonly MentionedFile[];
  wordTokens?: string[];
}) {
  const inline = tokenMentions(heldInDraft([...mentions], text));
  const tokens = tokensOf(inline);
  /** An edit of whole tokens, put through the field as typing is, since the browser undoes only that. */
  const replacingRef = useRef(false);
  const replace = (start: number, end: number, put = '', pasted?: readonly MentionedFile[]) => {
    const textarea = textareaRef.current;
    textarea?.setSelectionRange(start, end);
    replacingRef.current = true;
    document.execCommand?.(put ? 'insertText' : 'delete', false, put);
    replacingRef.current = false;
    flushSync(() => setText(text.slice(0, start) + put + text.slice(end), pasted));
    textarea?.setSelectionRange(start + put.length, start + put.length);
  };

  const handleCopy = (e: ClipboardEvent<HTMLTextAreaElement>) => {
    const { selectionStart, selectionEnd } = e.currentTarget;
    if (!copyDraft(e.clipboardData, text.slice(selectionStart, selectionEnd), inline)) return;
    e.preventDefault();
    if (e.type === 'cut') replace(selectionStart, selectionEnd);
  };

  const handlePaste = (e: ClipboardEvent<HTMLTextAreaElement>) => {
    const copied = pastedDraft(e.clipboardData);
    if (!copied) return;
    e.preventDefault();
    const { selectionStart, selectionEnd } = e.currentTarget;
    const rest = heldInDraft(inline, text.slice(0, selectionStart) + text.slice(selectionEnd));
    const back = readGivenBack(copied.text, copied.mentions, rest, { left: mentions.filter((f) => !rest.some((r) => r === f)) });
    replace(selectionStart, selectionEnd, back.text, back.mentions);
  };

  // Neither end of a selection, nor a caret, rests inside a token, where a
  // keystroke would break it and lose the mention: it steps across, on the way it
  // was already going, so a selection takes a token whole or not at all.
  const lastSelectionRef = useRef({ start: 0, end: 0 });
  const handleSelect = (e: SyntheticEvent<HTMLTextAreaElement>) => {
    const textarea = e.currentTarget;
    const { selectionStart, selectionEnd, selectionDirection, value } = textarea;
    const stepOut = (at: number, was: number) => {
      const inside = tokenAround(value, at, tokens);
      if (!inside) return at;
      return was >= inside.end ? inside.start : inside.end;
    };
    const last = lastSelectionRef.current;
    const end = stepOut(selectionEnd, last.end);
    const start = selectionStart === selectionEnd ? end : stepOut(selectionStart, last.start);
    if (start !== selectionStart || end !== selectionEnd) textarea.setSelectionRange(start, end, selectionDirection ?? undefined);
    lastSelectionRef.current = { start, end };
  };

  /** For an edit that reached the field whatever it did: `next`, or what keeps a token it cut into whole. */
  const pendingCaretRef = useRef<number | null>(null);
  const keepWhole = ({ target, nativeEvent }: ChangeEvent<HTMLTextAreaElement>) => {
    const { value: next, selectionStart: caret } = target;
    // An undo or a redo brings back a text whose tokens were whole.
    const { inputType } = nativeEvent as Partial<InputEvent>;
    if (replacingRef.current || inputType === 'historyUndo' || inputType === 'historyRedo') return next;
    const kept = keepTokensWhole(text, next, tokens, caret);
    if (!kept) return next;
    pendingCaretRef.current = kept.caret;
    return kept.text;
  };
  useLayoutEffect(() => {
    if (pendingCaretRef.current === null) return;
    textareaRef.current?.setSelectionRange(pendingCaretRef.current, pendingCaretRef.current);
    pendingCaretRef.current = null;
  }, [text, textareaRef]);

  /** `end` is where the pressed token ends: the same one can be in the draft twice. */
  const handleQuotePress = (end: number) => {
    focusWithoutRing(textareaRef.current);
    textareaRef.current?.setSelectionRange(end, end);
  };

  /** Returns true when a whole token took the key. */
  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    const caret = e.currentTarget.selectionStart;
    if (caret !== e.currentTarget.selectionEnd) return false;

    if (e.key === 'Backspace') {
      // A token goes whole: half a skill's name is no skill, only stray text.
      const before = text.slice(0, caret);
      const token = tokens.find((tok) => before.endsWith(tok) || before.endsWith(`${tok} `))
        ?? wordTokens.find((tok) => new RegExp(`${wordTokenPattern(tok)} ?$`).test(before));
      if (token) {
        e.preventDefault();
        replace(before.lastIndexOf(token), caret);
        return true;
      }
    }

    if (e.key === 'Delete') {
      const token = tokens.find((tok) => text.startsWith(tok, caret));
      if (token) {
        e.preventDefault();
        replace(caret, caret + token.length);
        return true;
      }
    }
    return false;
  };

  return { handleSelect, handleQuotePress, handleKeyDown, handleCopy, handlePaste, keepWhole };
}

/**
 * The whole words of the draft. A quote, a thread or a bot lives exactly as long
 * as its token is there, which is why nothing here removes one from
 * `mentionedFiles`: an undo that brings the token back brings it back. Rendering lives in `DraftTokenLayer`.
 */
export function useDraftTokens({
  textareaRef,
  message,
  setMessage,
  mentions: { mentionedFiles, setMentionedFiles, removeMention },
  draftTokens,
  onEdit,
}: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  message: string;
  setMessage: Dispatch<SetStateAction<string>>;
  mentions: Pick<MentionsMachine, 'mentionedFiles' | 'setMentionedFiles' | 'removeMention'>;
  /** The words of the draft that stand for a skill or a file. */
  draftTokens: string[];
  /** After an edit made here, which no change of the field tells of. `pasted` are the mentions it brought. */
  onEdit: (draft: string, pasted: readonly MentionedFile[]) => void;
}) {
  const heldMentions = useMemo(() => heldInDraft(mentionedFiles, message), [mentionedFiles, message]);
  const inline = useMemo(() => tokenMentions(heldMentions), [heldMentions]);
  const chips = useMemo(() => heldMentions.filter((f) => f.kind === 'chip'), [heldMentions]);

  const addQuote = useCallback((quote: QuoteContext) => {
    const textarea = textareaRef.current;
    const draft = textarea?.value ?? message;
    const held = heldInDraft(mentionedFiles, draft);
    const same = held.find((f) => sameMention(f, quote));
    if (same) {
      // The same text quoted again with something new to say keeps what was said.
      if (quote.reply) setMentionedFiles((prev) => prev.map((f) => (f === same && f.kind === 'quote' ? { ...f, reply: quote.reply } : f)));
      return;
    }
    const { taken, left } = tokensByPlace(mentionedFiles, draft);
    const token = quoteToken(quote.snippet, taken, left);
    const at = textarea?.selectionEnd ?? draft.length;
    const before = draft.slice(0, at);
    const placed = `${before}${before && !/\s$/.test(before) ? ' ' : ''}${token} `;
    const after = draft.slice(at).replace(/^ /, '');
    // Committed before the caret moves, as a pick from the menus is.
    flushSync(() => {
      setMessage(placed + after);
      setMentionedFiles((prev) => withAdded(prev, [{ ...quote, token }]));
    });
    focusWithoutRing(textarea);
    textarea?.setSelectionRange(placed.length, placed.length);
  }, [textareaRef, message, mentionedFiles, setMentionedFiles, setMessage]);

  const whole = useWholeTokens({
    textareaRef,
    text: message,
    setText: (next, pasted = []) => {
      setMessage(next);
      onEdit(next, pasted);
      if (pasted.length > 0) setMentionedFiles((prev) => withAdded(prev, pasted));
    },
    mentions: mentionedFiles,
    wordTokens: draftTokens,
  });

  /** Returns true when a whole token or a chip took the key. */
  const handleKeyDown = useCallback((e: KeyboardEvent<HTMLTextAreaElement>) => {
    const { selectionStart, selectionEnd } = e.currentTarget;
    // A chip sits where the draft starts, so backing into it takes it out.
    const lastChip = chips.at(-1);
    if (e.key === 'Backspace' && selectionStart === 0 && selectionEnd === 0 && lastChip) {
      e.preventDefault();
      removeMention(lastChip);
      return true;
    }
    return whole.handleKeyDown(e);
  }, [chips, removeMention, whole]);

  return { ...whole, heldMentions, inline, chips, addQuote, handleKeyDown };
}
