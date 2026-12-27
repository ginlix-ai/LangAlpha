import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type Dispatch, type KeyboardEvent, type RefObject, type SetStateAction } from 'react';
import { flushSync } from 'react-dom';
import { findTriggerIndex } from './chat-input.helpers';
import { botsInDraft, botToken, mentionBotMenu, menuRows, reworded, type BotMenu, type MentionBot } from './chat-input.botMentions';

const NONE_PICKED: ReadonlyMap<string, string> = new Map();
const NO_MENU: BotMenu = { here: [], others: [], moreOf: null };

/**
 * The `@` bot machine of a group chat's composer: trigger detection, the
 * menu (`chat-input.botMentions`), picking and its keys, and which bots
 * the draft calls. Rendering lives in `BotMentionList`. With no bots it never
 * opens. The keys are the menu's only while a row can be picked: over a
 * teammate's bot, or one past what a message calls, Enter still sends.
 *
 * A bot's word can change while a draft holds it, as a second bot with its
 * handle comes or goes. A picked bot's word in the draft then changes with
 * it, and never calls another bot.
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

  /** Which bot was picked for each word the draft took from the menu. */
  const [picked, setPicked] = useState<ReadonlyMap<string, string>>(NONE_PICKED);
  const calledBots = useMemo(
    () => botsInDraft(message, bots).filter((bot) => (picked.get(botToken(bot)) ?? bot.bot_id) === bot.bot_id),
    [message, bots, picked],
  );

  const caretAfter = useRef<[number, number] | null>(null);
  useLayoutEffect(() => {
    const moves = new Map<string, string>();
    const gone: [string, string][] = [];
    const held: [string, string][] = [];
    for (const [token, id] of picked) {
      const bot = bots.find((b) => b.bot_id === id && b.mine);
      if (bot && botToken(bot) !== token) moves.set(token, botToken(bot));
      if (bot) held.push([botToken(bot), id]);
      else gone.push([token, id]);
    }
    if (!moves.size) return;
    // Last wins: a bot still here takes the word of one that is gone.
    setPicked(new Map([...gone, ...held]));
    const next = reworded(message, moves);
    if (next.text === message) return;
    const el = textareaRef.current;
    if (el && el === document.activeElement) caretAfter.current = [next.at(el.selectionStart), next.at(el.selectionEnd)];
    setMentionStart((start) => (start < 0 ? start : next.at(start)));
    setMessage(next.text);
  }, [bots, picked, message, setMessage, textareaRef]);
  // A value set from code sends the caret to the end.
  useLayoutEffect(() => {
    if (!caretAfter.current) return;
    textareaRef.current?.setSelectionRange(...caretAfter.current);
    caretAfter.current = null;
  }, [message, textareaRef]);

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
    // A word taken out of the draft is free to call whoever has it now.
    setPicked((prev) => {
      const words = new Set(val.split(/\s+/));
      const kept = [...prev].filter(([token]) => words.has(token));
      return kept.length === prev.size ? prev : new Map(kept);
    });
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
    flushSync(() => {
      setPicked((prev) => new Map(prev).set(token, row.bot.bot_id));
      setMessage(before + token + ' ' + after);
    });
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
