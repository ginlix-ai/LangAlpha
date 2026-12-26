import { useCallback, useEffect, useMemo, useRef, useState, type Dispatch, type KeyboardEvent, type RefObject, type SetStateAction } from 'react';
import { flushSync } from 'react-dom';
import { findTriggerIndex } from './chat-input.helpers';
import { botsInDraft, botToken, mentionBotMenu, menuRows, type BotMenu, type MentionBot } from './chat-input.botMentions';

const NO_MENU: BotMenu = { here: [], others: [], moreOf: null };

/**
 * The `@` bot machine of a group chat's composer: trigger detection, the
 * menu (`chat-input.botMentions`), picking and its keys, and which bots
 * the draft calls. Rendering lives in `BotMentionList`. With no bots it never
 * opens. The keys are the menu's only while a row can be picked: over a
 * teammate's bot, or one past what a message calls, Enter still sends.
 */
export function useBotMentions({ textareaRef, message, setMessage, bots }: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  message: string;
  setMessage: Dispatch<SetStateAction<string>>;
  bots: readonly MentionBot[];
}) {
  const [typing, setTyping] = useState(false);
  const open = typing && bots.length > 0;
  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const [mentionStart, setMentionStart] = useState(-1);
  const listRef = useRef<HTMLDivElement>(null);

  const calledBots = useMemo(() => botsInDraft(message, bots), [message, bots]);
  const menu = useMemo(() => (open ? mentionBotMenu(bots, query, calledBots) : NO_MENU), [open, bots, query, calledBots]);
  const rows = useMemo(() => menuRows(menu), [menu]);
  /** The indexes of the rows that can be picked. */
  const picks = useMemo(() => rows.flatMap((row, idx) => (row.blocked === null ? [idx] : [])), [rows]);

  // A new list starts on its first row that can be picked.
  const [listed, setListed] = useState(picks);
  if (listed !== picks) {
    setListed(picks);
    setActiveIndex(picks[0] ?? 0);
  }

  useEffect(() => {
    if (!open || !listRef.current) return;
    listRef.current.querySelectorAll('.mention-autocomplete-item')[activeIndex]?.scrollIntoView({ block: 'nearest' });
  }, [activeIndex, open]);

  const close = useCallback(() => {
    setTyping(false);
    setMentionStart(-1);
    setQuery('');
  }, []);

  /** Open/refresh the menu when the cursor sits inside an `@…` token. */
  const detectTrigger = useCallback((val: string, cursorPos: number) => {
    const atIdx = bots.length ? findTriggerIndex(val, cursorPos, '@') : -1;
    if (atIdx < 0) { close(); return; }
    setMentionStart(atIdx);
    setQuery(val.slice(atIdx + 1, cursorPos));
    setTyping(true);
  }, [bots.length, close]);

  /** Puts the bot's `@handle` of the row at `idx` where the `@` was typed. */
  const select = useCallback((idx: number) => {
    const row = rows[idx];
    if (mentionStart < 0 || !row || row.blocked !== null) return;
    const cursorPos = textareaRef.current?.selectionStart ?? message.length;
    const before = message.slice(0, mentionStart);
    const after = message.slice(cursorPos).replace(/^ /, '');
    const token = botToken(row.bot);
    // Committed before the caret moves, as `useMentions` does for a file.
    flushSync(() => setMessage(before + token + ' ' + after));
    close();
    const caret = before.length + token.length + 1;
    textareaRef.current?.focus();
    textareaRef.current?.setSelectionRange(caret, caret);
  }, [rows, mentionStart, message, setMessage, textareaRef, close]);

  /** Returns true when the menu consumed the key. */
  const handleKeyDown = useCallback((e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (!open) return false;
    if (e.key === 'Escape') {
      e.preventDefault();
      setTyping(false);
      return true;
    }
    if (!picks.length) return false;
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      const step = e.key === 'ArrowDown' ? 1 : -1;
      setActiveIndex((prev) => {
        const at = picks.indexOf(prev);
        return picks[at < 0 ? 0 : (at + step + picks.length) % picks.length];
      });
      return true;
    }
    if (e.key === 'Enter' || e.key === 'Tab') {
      e.preventDefault();
      select(activeIndex);
      return true;
    }
    return false;
  }, [open, picks, activeIndex, select]);

  return { open, menu, calledBots, activeIndex, setActiveIndex, listRef, select, detectTrigger, handleKeyDown, close };
}
