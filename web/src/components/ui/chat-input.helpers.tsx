import { Bot, HardDriveDownload, MessageCircleDashed, Shrink, Terminal } from 'lucide-react';
import type { ChipContext, FileMention, QuoteContext, MentionedFile, SlashCommand, ThreadMention } from './chat-input.types';
import type { ComposerNotice } from './chat-input.notices';
import type { ModelMetadataEntry } from '@/hooks/useFilteredModels';
import { TWEEN } from '@/lib/motion';

/** The box with `text` put back: into it when empty, else after what is
 *  typed, a blank line between, and never twice. */
export function withGivenBack(typed: string, text: string): string {
  const kept = typed.trimEnd();
  if (!kept) return text;
  if (kept === text || kept.endsWith(`\n\n${text}`)) return typed;
  return `${kept}\n\n${text}`;
}

/** The popover and its control announce the full message. */
export function noticeLabel({ title, text }: ComposerNotice): string {
  return title ? `${title}\n${text}` : text;
}

/** Return the appropriate icon for a slash command. */
export function getSlashCommandIcon(cmd: SlashCommand, className: string) {
  if (cmd.type === 'side-chat') return <MessageCircleDashed className={className} />;
  if (cmd.type === 'subagent') return <Bot className={className} />;
  if (cmd.name === 'offload') return <HardDriveDownload className={className} />;
  if (cmd.type === 'action') return <Shrink className={className} />;
  return <Terminal className={className} />;
}

/* --- MOTION ---
 * What the composer adds and takes away, as framer props on the motion
 * tokens. Opacity and transform only: nothing here tweens a height or a
 * width, so a row reflows once, when a chip arrives or after it has gone. */

/** A chip or pill joining the draft, and leaving it. */
export const CHIP_PRESENCE = {
  initial: { opacity: 0, scale: 0.95 },
  animate: { opacity: 1, scale: 1, transition: TWEEN.quick },
  exit: { opacity: 0, scale: 0.95, transition: TWEEN.exit },
};

/** The slash and @mention menus. They open above the composer, so this is
 *  `.pop-in[data-side='top']` (styles/animations.css) in framer, which keeps
 *  the list a menu last showed on screen through its exit. */
export const MENU_PRESENCE = {
  initial: { opacity: 0, y: 8, scale: 0.95 },
  animate: { opacity: 1, y: 0, scale: 1, transition: TWEEN.quick },
  exit: { opacity: 0, scale: 0.95, transition: TWEEN.exit },
};

/** The same menus under a composer that sits high on its page. */
export const MENU_PRESENCE_BELOW = { ...MENU_PRESENCE, initial: { opacity: 0, y: -8, scale: 0.95 } };

/** One passage from one place: the same words on other lines are another quote. */
const quotedFrom = ({ from }: QuoteContext) => (from.kind === 'file' ? `@${from.path}:${from.lineStart ?? ''}-${from.lineEnd ?? ''}` : from.speaker);

type SideChip = Extract<ChipContext, { source: 'side-chat' }>;

function sameSideChat(a: SideChip, b: SideChip) {
  return a.parentId === b.parentId && a.sideId === b.sideId;
}

/** The same words in two replies are two passages, as far as each is known. */
const sameMessage = ({ from: a }: QuoteContext, { from: b }: QuoteContext) => (
  a.kind !== 'message' || b.kind !== 'message' || !a.message || !b.message || a.message === b.message
);

type Mention = FileMention | ThreadMention | QuoteContext | ChipContext;

/** The word of the draft a file or a thread stands as; none for a quote, whose
 *  token is no word, or a chip, which the draft does not hold. */
export const mentionWords = (mentions: readonly MentionedFile[]): string[] =>
  mentions.flatMap((f) => (f.kind === 'file' ? [`@${f.path}`] : f.kind === 'thread' ? [f.token] : []));

export function sameMention(a: Mention, b: Mention): boolean {
  if (a.kind === 'thread') return b.kind === 'thread' && a.ref === b.ref;
  if (a.kind === 'file') return b.kind === 'file' && a.path === b.path;
  if (a.kind === 'quote') return b.kind === 'quote' && a.snippet === b.snippet && quotedFrom(a) === quotedFrom(b) && sameMessage(a, b);
  if (a.source === 'side-chat') {
    return b.kind === 'chip' && b.source === 'side-chat' && sameSideChat(a, b)
      && a.after === b.after && a.bookmark === b.bookmark && a.snippet === b.snippet;
  }
  return b.kind === 'chip' && a.source === b.source && a.path === b.path && a.locator === b.locator && a.snippet === b.snippet;
}

// Stop may return successive ranges in a different order from the draft.
// Follow their bookmarks so a cap inside 2–4 keeps 1 and 2–4 intact. A
// quote or a versioned reference can't be split safely by editing its text.
function cutsRestoredRange(ranges: SideChip[], next: SideChip) {
  const reachable = new Set([next.after]);
  for (const range of ranges.sort((a, b) => a.throughTurn - b.throughTurn)) {
    if (!reachable.has(range.after)) continue;
    if (range.throughTurn > next.throughTurn) return true;
    if (range.throughTurn < next.throughTurn) reachable.add(range.bookmark);
  }
  return false;
}

export function refreshSideChat(held: MentionedFile[], next: SideChip) {
  const matches = (f: MentionedFile): f is SideChip =>
    f.kind === 'chip' && f.source === 'side-chat' && sameSideChat(f, next);
  if (!next.reset && cutsRestoredRange(held.filter(matches), next)) return held;

  const result: MentionedFile[] = [];
  let added = false;
  for (const f of held) {
    if (!matches(f)) {
      result.push(f);
      continue;
    }
    if (!added) result.push(next);
    added = true;
    if (!next.reset && f.throughTurn > next.throughTurn) result.push(f);
  }
  if (!added) result.push(next);
  return result;
}

/**
 * A stable key per pill. Removing a pill must not rename the ones after it,
 * or each would leave and arrive again; two pills alike in every field the
 * draft can tell apart are numbered in order.
 */
export function mentionPillKeys(chips: ChipContext[]): string[] {
  const seen = new Map<string, number>();
  return chips.map((f) => {
    // A refresh can extend the same range. Keep its pill mounted as the end moves.
    const base = f.source === 'side-chat'
      ? ['side-chat', f.parentId, f.sideId, f.after].join('::')
      : [f.path, f.label, f.locator, f.source, f.snippet.length].join('::');
    const n = seen.get(base) ?? 0;
    seen.set(base, n + 1);
    return n ? `${base}::${n}` : base;
  });
}

/* --- CONSTANTS --- */
export const MAX_FILES = 5;
export const PASTE_PILL_MIN_CHARS = 1500;
export const PASTE_PILL_MIN_LINES = 15;

/**
 * A paste this large would flood the draft — the composer stages it as a
 * removable pill instead and flattens it back into the message on send.
 */
export function isLargePaste(text: string): boolean {
  if (text.length >= PASTE_PILL_MIN_CHARS) return true;
  let lines = 1;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '\n' && ++lines >= PASTE_PILL_MIN_LINES) return true;
  }
  return false;
}
export const BUILTIN_SLASH_COMMANDS = [
  { type: 'subagent', name: 'subagent' },
  { type: 'action', name: 'compact', aliases: ['compaction', 'summarize'] },
  { type: 'action', name: 'offload', aliases: ['truncate'] },
];

/**
 * Index of the `@`/`/` token the cursor is currently inside, or -1.
 *
 * Scans left from the cursor and stops at the first whitespace: the trigger
 * only counts at a word start (beginning of the draft or after whitespace), so
 * `foo@bar` and a URL's slashes never open a menu.
 */
export function findTriggerIndex(value: string, cursorPos: number, trigger: '@' | '/'): number {
  for (let i = cursorPos - 1; i >= 0; i--) {
    const ch = value[i];
    if (ch === trigger) {
      return i === 0 || /\s/.test(value[i - 1]) ? i : -1;
    }
    if (/\s/.test(ch)) return -1;
  }
  return -1;
}

/**
 * Slash-menu sort key (lower sorts first). Prefix matches (name/alias starts
 * with the query, char-by-char) rank above substring-only matches; within a
 * tier, system/service commands rank above skills. Combined: prefix+system 0,
 * prefix+skill 1, substring+system 2, substring+skill 3.
 */
export function slashRank(item: SlashCommand, query: string): number {
  const isPrefix =
    item.name.toLowerCase().startsWith(query) ||
    !!item.aliases?.some((a) => a.toLowerCase().startsWith(query));
  const isSkill = item.type === 'skill';
  return (isPrefix ? 0 : 2) + (isSkill ? 1 : 0);
}

/** Short display name for a model key: the manifest's authored name when the
 *  metadata carries one, else one derived from the key. */
export function getModelDisplayName(key: string | null, metadata?: Record<string, ModelMetadataEntry>): string {
  if (!key) return '';
  const authored = metadata?.[key]?.display_name;
  if (authored) return authored;
  // A subscription's twin of a model is the same model, so it takes its name.
  // A name the user gave a model of their own is theirs, suffix and all.
  let name = metadata?.[key]?.is_custom_model ? key : key.replace(/-oauth$/, '');
  // Strip common provider prefixes
  for (const prefix of ['claude-', 'gpt-', 'chatgpt-', 'o1-', 'o3-', 'o4-']) {
    if (name.startsWith(prefix)) { name = name.slice(prefix.length); break; }
  }
  // Convert version-like patterns: "opus-4-6" → "Opus 4.6", "sonnet-4-6" → "Sonnet 4.6"
  name = name
    .replace(/-(\d+)-(\d+)/, ' $1.$2')
    .replace(/-(\d+\.\d+)/, ' $1')
    .replace(/-/g, ' ')
    .replace(/\b\w/g, (c: string) => c.toUpperCase());
  return name;
}

/** An empty prompt opens the composer. Only a leading command changes the destination. */
export function sideChatPrompt(text: string): string | null {
  const command = /^\s*\/(?:btw|side)(?:\s+|$)/i.exec(text);
  return command ? text.slice(command[0].length) : null;
}
