import { sameMention } from './chat-input.helpers';
import { formatThreadLink, rewriteThreadLinks, threadMention } from './chat-input.threadMentions';
import { escapeToken, FILL_TAIL, JOIN, mintToken, shown, TOKEN_LEAD } from './chat-input.tokens';
import type { BotMention, MentionedFile, QuoteContext, ThreadMention, TokenMention } from './chat-input.types';
import { ADDRESS, mapOutsideCode } from '@/pages/ChatAgent/utils/markdownSegments';
import { formatQuoteBlock, rewriteQuoteBlocks, rewriteTyped } from './chat-input.wire';

/** A token while `readGivenBack` reads the text around it. Its first is past the one `blocksOutsideCode` marks code with. */
const MASK_FROM = 0xe001;
const MASK = new RegExp(`${JOIN}([\\ue001-\\uf8ff])${JOIN}`, 'g');

/** What a quote's chip reads: where the quote starts, on one line. */
export function quotePreview(snippet: string): string {
  const firstLine = snippet.split('\n').find((line) => line.trim()) ?? '';
  return firstLine.trim().replace(/\s+/g, ' ');
}

/** What stands for a quote in the draft: where the quote starts. */
export const quoteToken = (snippet: string, taken: readonly string[], left: readonly string[] = []): string => mintToken(quotePreview(snippet), taken, left);

/** One of the person's bots as the draft holds it. */
export const botMention = ({ handle, name }: Pick<BotMention, 'handle' | 'name'>, taken: readonly string[] = [], left: readonly string[] = []): BotMention => (
  { kind: 'bot', handle, name, token: mintToken(name, taken, left, FILL_TAIL) }
);

/** Those of `mentions` the draft holds as a token. */
export const tokenMentions = (mentions: readonly MentionedFile[]): TokenMention[] => (
  mentions.filter((f) => f.kind === 'quote' || f.kind === 'thread' || f.kind === 'bot')
);
export const tokensOf = (mentions: readonly MentionedFile[]) => tokenMentions(mentions).map((f) => f.token);
/** What is held once `added` joins it. One whose token was deleted stays, for an undo that brings it back. */
export const withAdded = (held: readonly MentionedFile[], added: readonly MentionedFile[]): MentionedFile[] => [
  ...held.filter((f) => !added.some((m) => ('token' in f && 'token' in m ? f.token === m.token : sameMention(f, m)))), ...added,
];

/** The tokens of `mentions` that `text` holds, and those only an undo would bring back. */
export function tokensByPlace(mentions: readonly MentionedFile[], text: string): { taken: string[]; left: string[] } {
  const tokens = tokensOf(mentions);
  return { taken: tokens.filter((token) => text.includes(token)), left: tokens.filter((token) => !text.includes(token)) };
}

/** What carries on a word, a path or code: before an `@word`, and after one. */
const RUNS_IN = '[\\w@/.#`-]';
const RUNS_ON = '[\\w-]|[./#:!]\\w';
const RUNS_IN_AT_END = new RegExp(`${RUNS_IN}$`);
const RUNS_ON_AT_START = new RegExp(`^(?:${RUNS_ON})`);

/** A `/skill`, `@file` or `@bot` where it is a word of its own: a bracket or a
 *  sentence may close around it, but nothing carry on the word or its path. */
export const wordTokenPattern = (token: string) => `(?<!${RUNS_IN})${escapeToken(token)}(?!${RUNS_ON})`;

/** What has a token lasts as long as it does: a host can replace the draft wholesale. */
export const heldInDraft = <M extends MentionedFile>(mentions: M[], draft: string): M[] => (
  mentions.filter((f) => f.kind === 'file' || f.kind === 'chip' || draft.includes(f.token))
);

/** The token the caret is strictly inside, whose text a keystroke there would break. */
export function tokenAround(text: string, caret: number, tokens: string[]): { start: number; end: number } | null {
  for (const token of tokens) {
    for (let start = text.indexOf(token); start >= 0 && start < caret; start = text.indexOf(token, start + 1)) {
      if (caret < start + token.length) return { start, end: start + token.length };
    }
  }
  return null;
}

/**
 * The draft as it goes out, what each token stands for where it sits: a quote's
 * block, a thread's link, a bot's `@handle`. A thread `mayName` refuses goes as
 * its handle, without its title. One pass, because a quote's text may hold the
 * words of another's token. A token's marks that stand for nothing here, pasted
 * in from elsewhere, are nothing for the agent to read.
 */
export function spellOutMentions(draft: string, mentions: readonly TokenMention[], mayName: (thread: ThreadMention) => boolean = () => true): string {
  const byToken = new Map(mentions.map((f) => [f.token, f]));
  const tokens = new RegExp([...[...byToken.keys()].map(escapeToken), TOKEN_LEAD, JOIN].join('|'), 'g');
  let out = '';
  let read = 0;
  // A chip bounds itself in the draft. In the message, text hard against a bot's
  // handle would join it, and an image's mark or an escape would take a link.
  let handle = false;
  const put = (text: string) => {
    if (!text) return;
    out += handle && RUNS_ON_AT_START.test(text) ? ` ${text}` : text;
    handle = false;
  };
  for (const { 0: token, index } of draft.matchAll(tokens)) {
    put(draft.slice(read, index));
    read = index + token.length;
    const mention = byToken.get(token);
    if (mention?.kind === 'quote') put(formatQuoteBlock(mention));
    else if (mention?.kind === 'thread' && mayName(mention)) put(`${/[!\\]$/.test(out) ? ' ' : ''}${formatThreadLink(mention)}`);
    else if (mention) {
      put(`${RUNS_IN_AT_END.test(out) ? ' ' : ''}@${mention.kind === 'bot' ? mention.handle : mention.ref}`);
      handle = true;
    }
  }
  put(draft.slice(read));
  return mentions.some((f) => f.kind === 'quote') ? out.trim() : out;
}

/**
 * An edit no key handler saw (Android's Backspace, a spellcheck, a drop) that cut
 * into a token takes all of it, or lands beside it if it only added text. Null
 * when no token was touched in part.
 */
export function keepTokensWhole(before: string, after: string, tokens: string[], caret: number): { text: string; caret: number } | null {
  // Read from where the edit ended, since every token starts with the same lead:
  // told only the two texts, a diff runs on from one token into the next.
  let suffix = after.length - caret;
  if (!before.endsWith(after.slice(caret))) {
    suffix = 0;
    const most = Math.min(before.length, after.length);
    while (suffix < most && before[before.length - 1 - suffix] === after[after.length - 1 - suffix]) suffix += 1;
  }
  const shortest = Math.min(before.length, after.length) - suffix;
  let prefix = 0;
  while (prefix < shortest && before[prefix] === after[prefix]) prefix += 1;
  let start = prefix;
  let end = before.length - suffix;
  const added = after.slice(prefix, after.length - suffix);
  let touched = false;
  for (const token of tokens) {
    for (let at = before.indexOf(token); at !== -1; at = before.indexOf(token, at + 1)) {
      const tokenEnd = at + token.length;
      const whole = prefix <= at && tokenEnd <= before.length - suffix;
      const cuts = prefix < tokenEnd && before.length - suffix > at;
      const inside = prefix === before.length - suffix && at < prefix && prefix < tokenEnd;
      if (inside) {
        start = tokenEnd;
        end = tokenEnd;
        touched = true;
      } else if (cuts && !whole) {
        start = Math.min(start, at);
        end = Math.max(end, tokenEnd);
        touched = true;
      }
    }
  }
  if (!touched) return null;
  return { text: before.slice(0, start) + added + before.slice(end), caret: start + added.length };
}

/** Drafts and plain messages that come back as one draft, in order, the tokens of each told apart from those before it. */
export function joinDrafts(parts: readonly (string | { text: string; mentions: readonly MentionedFile[] })[]): { text: string; mentions: MentionedFile[] } {
  const mentions: MentionedFile[] = [];
  const texts = parts.map((part) => {
    if (typeof part === 'string') return part;
    const back = readGivenBack(part.text, tokenMentions(part.mentions), mentions);
    mentions.push(...part.mentions.filter((f) => f.kind === 'file' || f.kind === 'chip'), ...back.mentions);
    return back.text;
  });
  return { text: texts.filter(Boolean).join('\n'), mentions };
}

/** One mention for the same thing. A passage quoted twice, each time with something else said, is two. */
const standsForSame = (a: TokenMention, b: QuoteContext | ThreadMention | BotMention) => (
  sameMention(a, b) && (a.kind !== 'quote' || b.kind !== 'quote' || a.reply === b.reply)
);

/**
 * What comes back to a draft that holds `held`, and held `left` before their
 * tokens were deleted. A token is how the send finds what it stands for, so a
 * returning one stands on the token the draft has for the same thing, and takes
 * new words when its own now stand for something else. A message returns spelled
 * out, so its quote blocks, thread links and the handles of `bots` read back
 * into tokens too.
 */
export function readGivenBack(
  text: string, mentions: readonly MentionedFile[], held: readonly MentionedFile[],
  { bots = [], left = [] }: { bots?: readonly Pick<BotMention, 'handle' | 'name'>[]; left?: readonly MentionedFile[] } = {},
): { text: string; mentions: MentionedFile[] } {
  const known = tokenMentions(held);
  const gone = tokenMentions(left);
  const goneTokens = tokensOf(left);
  const taken = [...tokensOf(held), ...tokensOf(mentions)];
  const fresh: MentionedFile[] = [];
  const add = <M extends TokenMention>(mention: M): M => {
    taken.push(mention.token);
    known.push(mention);
    fresh.push(mention);
    return mention;
  };
  const clashes = (m: TokenMention) => known.some((f) => shown(f.token) === shown(m.token)) || gone.some((f) => f.token === m.token && !standsForSame(f, m));
  const renew = (m: TokenMention): TokenMention => {
    // Its own old token stands in no one's way, unless the draft holds that one too.
    const others = known.some((f) => f.token === m.token) ? taken : taken.filter((token) => token !== m.token);
    if (m.kind === 'quote') return { ...m, token: quoteToken(m.snippet, others, goneTokens) };
    return m.kind === 'bot' ? botMention(m, others, goneTokens) : threadMention(m, others, goneTokens);
  };

  const renamed = new Map(tokensOf(held).map((token) => [token, token]));
  for (const m of mentions) {
    if (m.kind === 'file' || m.kind === 'chip') {
      if (!held.some((p) => sameMention(p, m))) fresh.push(m);
      continue;
    }
    const same = known.find((f) => standsForSame(f, m)) ?? add(clashes(m) ? renew(m) : m);
    renamed.set(m.token, same.token);
  }

  // Each token is one private character while the rest is read, since its words
  // may themselves read as a quote, a link, a handle or code.
  const masked: string[] = [];
  const mask = (token: string) => `${JOIN}${String.fromCharCode(MASK_FROM + masked.push(token) - 1)}${JOIN}`;
  const unmask = (part: string) => part.replace(MASK, (_, char: string) => masked[char.charCodeAt(0) - MASK_FROM] ?? '');

  const swapped = renamed.size === 0 ? text : text.replace(
    new RegExp([...renamed.keys()].map(escapeToken).join('|'), 'g'), (token) => mask(renamed.get(token) ?? token),
  );
  const quoted = rewriteQuoteBlocks(swapped, (block) => {
    const quote = { ...block, snippet: unmask(block.snippet), ...(block.reply ? { reply: unmask(block.reply) } : {}) };
    return mask((known.find((f) => standsForSame(f, quote)) ?? add({ ...quote, token: quoteToken(quote.snippet, taken, goneTokens) })).token);
  });
  const read = rewriteTyped(quoted, (typed) => {
    const linked = rewriteThreadLinks(typed, (thread, link, at) => {
      // An image's address stays one, and so does a link with a token in its words.
      if (typed[at - 1] === '!' || link.includes(JOIN)) return link;
      const same = known.find((f) => f.kind === 'thread' && f.ref === thread.ref);
      const mention = same?.kind === 'thread' ? same : threadMention(thread, taken, goneTokens);
      // A label its token would not spell out again, a long one or a second one for the thread, stays a link.
      if (formatThreadLink(mention) !== link) return link;
      return mask((same ?? add(mention)).token);
    });
    if (bots.length === 0) return linked;
    const byHandle = new Map(bots.map((bot) => [`@${bot.handle}`, bot]));
    const handles = new RegExp([ADDRESS, ...[...byHandle.keys()].map(wordTokenPattern)].join('|'), 'g');
    return mapOutsideCode(linked, (prose, from) => prose.replace(handles, (word, at: number) => {
      const bot = byHandle.get(word);
      // An address is no handle, and code may end where the handle starts.
      if (!bot || RUNS_IN_AT_END.test(linked.slice(0, from + at))) return word;
      return mask((known.find((f) => f.kind === 'bot' && f.handle === bot.handle) ?? add(botMention(bot, taken, goneTokens))).token);
    }));
  });
  return { text: unmask(read), mentions: fresh };
}
