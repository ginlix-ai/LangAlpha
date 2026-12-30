import { useCallback, useEffect, useMemo, useRef, useState, type Dispatch, type KeyboardEvent, type RefObject, type SetStateAction } from 'react';
import { flushSync } from 'react-dom';
import { findTriggerIndex, refreshSideChat, sameMention } from './chat-input.helpers';
import { botMention, heldInDraft, tokensByPlace, withAdded } from './chat-input.draftTokens';
import { threadMention } from './chat-input.threadMentions';
import type { BotMention, ChipContext, FileMention, MentionedFile, ThreadMention } from './chat-input.types';
import type { MentionRow } from './chat-input.mentionMenu';
import { useMentionMenu, type MentionPlace } from './chat-input.useMentionMenu';

/** What a picked row is held as. One the draft has already keeps the token it has there. */
function picked(row: MentionRow, mentions: readonly MentionedFile[], draft: string): FileMention | ThreadMention | BotMention {
  if (row.kind === 'file') return { kind: 'file', path: row.path };
  const { taken, left } = tokensByPlace(mentions, draft);
  const mention = row.kind === 'bot' ? botMention(row.bot, taken, left) : threadMention(row.thread, taken, left);
  const known = heldInDraft([...mentions], draft).find((f) => sameMention(f, mention));
  return known?.kind === mention.kind ? { ...mention, token: known.token } : mention;
}

/**
 * The `@` machine: trigger detection, the menu of threads and bots
 * (`useMentionMenu`) or of files, picking and its keys, and what the draft
 * holds beside its words. Rendering lives in `MentionList`. A thread and a bot
 * are tokens of the draft, which the send spells out as a link and as
 * `@handle`; a file is the word `@path`. A bot's handle typed by hand is a word too.
 */
export function useMentions({
  textareaRef,
  message,
  setMessage,
  place,
  files,
  listsFiles,
}: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  message: string;
  setMessage: Dispatch<SetStateAction<string>>;
  place: MentionPlace;
  /** The files the menu can list, null while they load. */
  files: readonly string[] | null;
  /** The menu lists `files`, and threads and bots by handle alone. */
  listsFiles: boolean;
}) {
  const [mentionedFiles, setMentionedFiles] = useState<MentionedFile[]>([]);
  // Open while there is one: where the `@` stands, what follows it, and the row
  // chosen, by its key so rows a search adds above it do not move the choice.
  const [trigger, setTrigger] = useState<{ start: number; query: string; activeKey: string | null } | null>(null);
  const open = trigger !== null;
  const query = trigger?.query ?? '';
  const activeKey = trigger?.activeKey ?? null;
  const listRef = useRef<HTMLDivElement>(null);

  const { groups, bots, pending, handlePending, inBotChat, confinedTo } = useMentionMenu(place, open, query, listsFiles ? files : undefined);
  const rows = useMemo(() => groups.flatMap((group) => group.rows), [groups]);
  const activeIndex = Math.max(0, rows.findIndex((row) => row.key === activeKey));
  const active = rows[activeIndex];

  /** The words of the draft that stand for a file or a bot. */
  const words = useMemo(() => [...mentionedFiles.flatMap((f) => (f.kind === 'file' ? [`@${f.path}`] : [])), ...bots.map((bot) => `@${bot.handle}`)], [mentionedFiles, bots]);

  useEffect(() => {
    if (!open || !listRef.current) return;
    listRef.current.querySelectorAll('.mention-autocomplete-item')[activeIndex]?.scrollIntoView({ block: 'nearest' });
  }, [activeIndex, open]);

  const close = useCallback(() => setTrigger(null), []);
  const setActiveKey = useCallback((key: string) => setTrigger((now) => now && { ...now, activeKey: key }), []);

  /** Drop files whose `@path` text no longer appears in the draft. What has
   *  a token stays, unread, for an undo that brings it back. */
  const pruneRemoved = useCallback((val: string) => {
    setMentionedFiles((prev) => prev.filter((f) => f.kind !== 'file' || val.includes(`@${f.path}`)));
  }, []);

  /** Open/refresh the menu when the cursor sits inside an `@…` token. */
  const detectTrigger = useCallback((val: string, cursorPos: number) => {
    const atIdx = findTriggerIndex(val, cursorPos, '@');
    if (atIdx < 0) { close(); return false; }
    setTrigger({ start: atIdx, query: val.slice(atIdx + 1, cursorPos), activeKey: null });
    return true;
  }, [close]);

  /** Puts what the row names where the `@` was typed. */
  const select = useCallback((row: MentionRow) => {
    if (!trigger) return;
    const cursorPos = textareaRef.current?.selectionStart ?? message.length;
    const before = message.slice(0, trigger.start);
    const after = message.slice(cursorPos).replace(/^ /, '');
    const held = picked(row, mentionedFiles, message);
    const token = held.kind === 'file' ? `@${held.path}` : held.token;
    // Committed before the caret moves: a timer waits behind keystrokes already
    // queued, and would drag the caret back into what they typed.
    flushSync(() => {
      setMessage(`${before}${token} ${after}`);
      setMentionedFiles((prev) => withAdded(prev, [held]));
    });
    close();

    const caret = before.length + token.length + 1;
    textareaRef.current?.focus();
    textareaRef.current?.setSelectionRange(caret, caret);
  }, [trigger, message, mentionedFiles, setMessage, textareaRef, close]);

  const addMention = useCallback((mention: FileMention | ChipContext) => {
    setMentionedFiles((prev) => {
      if (mention.kind === 'chip' && mention.source === 'side-chat') {
        return refreshSideChat(prev, mention);
      }
      return prev.some((f) => sameMention(f, mention)) ? prev : [...prev, mention];
    });
  }, []);

  const removeMention = useCallback((chip: ChipContext) => {
    setMentionedFiles((prev) => prev.filter((f) => f !== chip));
  }, []);

  /** Returns true when the menu consumed the key. With no row to pick, Enter
   *  still sends, as an `@` word that names nothing is only text, but not while
   *  rows are on their way: it was meant for one of them. Nor does it pick what
   *  only leads for now while what the handle names is looked for. */
  const handleKeyDown = useCallback((e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (!open) return false;
    if (e.key === 'Escape') {
      e.preventDefault();
      close();
      return true;
    }
    const picks = e.key === 'Enter' || e.key === 'Tab';
    if (picks && (active ? handlePending && activeKey === null && !active.named : pending)) {
      e.preventDefault();
      return true;
    }
    if (!active) return false;
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      const step = e.key === 'ArrowDown' ? 1 : -1;
      setActiveKey(rows[(activeIndex + step + rows.length) % rows.length].key);
      return true;
    }
    if (picks) {
      e.preventDefault();
      select(active);
      return true;
    }
    return false;
  }, [open, pending, handlePending, rows, active, activeKey, activeIndex, select, setActiveKey, close]);

  // A link holds its thread's title, which only its own workspace's members may
  // read: from a draft that came to a shared one, the thread goes by its handle.
  const mayName = useCallback((f: ThreadMention) => !confinedTo || !f.workspaceId || f.workspaceId === confinedTo, [confinedTo]);

  const reset = useCallback(() => {
    setMentionedFiles([]);
    close();
  }, [close]);

  return {
    mentionedFiles,
    setMentionedFiles,
    open,
    /** The place of the row Enter takes; -1 with none. */
    activeIndex: active ? activeIndex : -1,
    /** What `MentionList` draws. */
    list: { listRef, groups, pending, query, listsFiles, inBotChat, activeKey: active?.key ?? null, onSelect: select, onHover: setActiveKey },
    words,
    bots,
    /** Whether a send may spell a held thread out with its title. */
    mayName,
    addMention,
    removeMention,
    pruneRemoved,
    detectTrigger,
    handleKeyDown,
    close,
    reset,
  };
}

export type MentionsMachine = ReturnType<typeof useMentions>;
