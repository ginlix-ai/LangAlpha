import type { TFunction } from 'i18next';
import { describeLocatorSize } from '@/pages/ChatAgent/utils/a1';
import { mapOutsideCode } from '@/pages/ChatAgent/utils/markdownSegments';
import { LA_AGENT_COMMAND } from '@/pages/ChatAgent/utils/laGrammar.generated';
import type { ChipContext, MentionedFile, QuoteContext, QuoteOrigin } from './chat-input.types';

/*
 * The text a message carries its context in, written on send and read back
 * wherever that message comes back, so the two directions live side by side.
 */

/** One more backtick than the longest run inside, so the body cannot close the fence. */
function fence(body: string): string {
  const longest = Math.max(2, ...Array.from(body.matchAll(/`+/g), (m) => m[0].length));
  const ticks = '`'.repeat(longest + 1);
  return `${ticks}\n${body}\n${ticks}`;
}

/**
 * Unicode tag characters draw as nothing yet a model can read them, which would
 * let a page hide words in a selection from the person making it. Removed before
 * any guard below looks at the text, since one inside `</quote>` hides it from them.
 * A lone surrogate goes too: two either side of a removed character would join into a new one.
 * The flags of England, Scotland and Wales are the only emoji spelled with them, and stay.
 */
const TAG_CHARS = /(\u{1F3F4}\u{E0067}\u{E0062}(?:\u{E0065}\u{E006E}\u{E0067}|\u{E0073}\u{E0063}\u{E0074}|\u{E0077}\u{E006C}\u{E0073})\u{E007F})|[\u{E0000}-\u{E007F}\p{Cs}]/gu;
const withoutTagChars = (text: string) => text.replace(TAG_CHARS, (_, flag?: string) => flag ?? '');

/** A sheet name or a path may carry `<` or `>` and a chart label a newline;
 *  neither survives inside `<summary>` as the text it was. */
const summaryText = (text: string) => withoutTagChars(text).replace(/[<>]/g, '').replace(/[\r\n]+/g, ' ');

/** Only the tag's own closer needs guarding, so the rest reaches the agent as it was selected. */
const guardCloser = (text: string, tag: string) => text
  // What already reads as a guarded closer gets an `&amp;`, so that reading it back can tell the two apart.
  .replace(new RegExp(`&((?:amp;)*lt;/\\s*${tag})`, 'gi'), '&amp;$1')
  .replace(new RegExp(`</(\\s*${tag})`, 'gi'), '&lt;/$1');
const unguard = (text: string, tag: string) => text
  .replace(new RegExp(`&lt;/(\\s*${tag})`, 'gi'), '</$1')
  .replace(new RegExp(`&amp;((?:amp;)*lt;/\\s*${tag})`, 'gi'), '&$1');
const attribute = (text: string) => withoutTagChars(text).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/[\r\n]+/g, ' ');
const fromAttribute = (text: string) => text.replace(/&quot;/g, '"').replace(/&#64;/g, '@').replace(/&lt;/g, '<').replace(/&amp;/g, '&');

/** A leading `@` is how a file reads, so a speaker's name is kept from starting with one. */
function quoteSource(from: QuoteOrigin): string {
  if (from.kind === 'message') return attribute(from.speaker).replace(/^@/, '&#64;');
  const lines = from.lineStart != null
    ? ` (lines ${from.lineStart}-${from.lineEnd}, ${from.lineCount} line${from.lineCount !== 1 ? 's' : ''})`
    : '';
  return attribute(`@${from.path}${lines}`);
}

const isFileSource = (rawSource: string) => rawSource.startsWith('@');

/** `quoteSource` read back. Only a file's name is left to label it by. */
function quoteOrigin(rawSource: string, snippet: string): QuoteOrigin {
  const source = fromAttribute(rawSource);
  if (!isFileSource(rawSource)) return { kind: 'message', speaker: source };
  const lines = /^(.*) \(lines (\d+)-(\d+), (\d+) lines?\)$/s.exec(source.slice(1));
  const path = lines ? lines[1] : source.slice(1);
  const name = path.slice(path.lastIndexOf('/') + 1);
  if (!lines) return { kind: 'file', path, label: name, lineCount: snippet.split('\n').length };
  const [lineStart, lineEnd, lineCount] = lines.slice(2).map(Number);
  const label = lineEnd !== lineStart ? `${name}:L${lineStart}-${lineEnd}` : `${name}:L${lineStart}`;
  return { kind: 'file', path, label, lineStart, lineEnd, lineCount };
}

/**
 * A quote as the agent reads it, and as the sent message reads it back
 * (`parseSentMessage`). The tags separate what was quoted and what the user said
 * about it from what they typed directly around it, which goes untagged, and a
 * reply always follows its quote, which is how the two are paired.
 */
export function formatQuoteBlock({ snippet, reply, from }: QuoteContext): string {
  const quote = `<quote source="${quoteSource(from)}">${guardCloser(withoutTagChars(snippet), 'quote')}</quote>`;
  return reply ? `${quote}\n<reply>${guardCloser(withoutTagChars(reply), 'reply')}</reply>` : quote;
}

/**
 * The `<details>` block a chip appends to the message on send. The summary is
 * what the agent reads first, so each source writes the one that tells it how to
 * treat the body: a label for pasted text, a hint for a live chart, and a
 * reopenable `@path#locator` for a sheet range.
 */
export function formatContextBlock(chip: ChipContext, t: TFunction): string {
  switch (chip.source) {
    case 'side-chat':
      return `\n<details>\n<summary>[Side chat · ${summaryText(chip.label)}]</summary>\n\n${fence(withoutTagChars(chip.snippet))}\n</details>`;
    case 'paste':
      return `\n<details>\n<summary>[${t('context.pastedText')}]</summary>\n\n${fence(chip.snippet)}\n</details>`;
    // A chart is a live view: the hint says what is on screen and nothing
    // more, so the agent fetches the bars itself rather than reading a copy.
    case 'chart':
      return `\n<details>\n<summary>[${t('context.chartInPanel')}: ${summaryText(chip.label)}]</summary>\n\n${chip.snippet}\n</details>`;
    // A locator names the spot in the file's own vocabulary (`Model!B4:D9`),
    // so the summary is the link that reopens it. The block below it may be
    // capped, and says so in its own first line.
    case 'range': {
      const described = describeLocatorSize(chip.locator);
      const size = described ? ` (${described})` : '';
      return `\n<details>\n<summary>@${summaryText(`${chip.path}#${chip.locator}`)}${size}</summary>\n\n${fence(withoutTagChars(chip.snippet))}\n</details>`;
    }
  }
}

/*
 * What the composer writes: a quote with its reply, or the `<details>` of a chip,
 * which is also how a quote went out before quotes had tags. A summary is a
 * `[label]` or an `@path`; any other `<details>` is what the person typed. A fence
 * is matched by its own length, since the body may hold shorter runs of backticks;
 * a chart's hint alone has none.
 */
const BLOCK_OPEN = '<quote source="([^"]*)">|\\n?<details>\\n<summary>(\\[[^\\n]*\\]|@[^\\n]*)</summary>\\n\\n';
const QUOTE_CLOSE = '</quote>';
const REPLY_OPEN = /\s*<reply>/y;
const REPLY_CLOSE = '</reply>';
const CHIP_CLOSE = '\n</details>';
const CHIP_FENCE = /(`{3,})\n/y;
/** Well past any message a person sends; what is past it just skips the check. */
const MAX_CODE_CHECKS = 100;
const MAX_CODE_LOOKAHEAD = 4096;
const MARK = '';

type Block = { index: number; end: number } & (
  | { kind: 'quote'; rawSource: string; snippet: string; reply?: string }
  | { kind: 'chip'; summary: string; body: string; fenced: boolean }
);

// fence() writes a wider delimiter than any run in its body. The first
// fence line at least as wide must be its own closer, never another chip's
// opener. Each line enters and leaves the stack at most once.
function nextFenceLines(content: string) {
  const ends = new Map<number, number>();
  const pending: { start: number; width: number }[] = [];
  for (const line of content.matchAll(/^`{3,}(?=\n)/gm)) {
    const width = line[0].length;
    while (pending.length && pending.at(-1)!.width <= width) {
      ends.set(pending.pop()!.start, line.index);
    }
    pending.push({ start: line.index, width });
  }
  return ends;
}

/**
 * The blocks of `content`, found by searching for each closer: a pattern spanning
 * opener to closer rescans the rest of the message for every opener left unclosed.
 * Once a closer is not there it is not there for any later opener either.
 */
function* allBlocks(content: string): Generator<Block | { kind: 'unfinishedFence'; index: number; end: number }> {
  const open = new RegExp(BLOCK_OPEN, 'g');
  let quotesClose = true;
  let repliesClose = true;
  let chipsClose = true;
  let nextClose = -1;
  let nextDetails = -1;
  let ends: Map<number, number> | undefined;
  for (let match = open.exec(content); match; match = open.exec(content)) {
    const start = open.lastIndex;
    let block: Block | null = null;
    if (match[1] != null) {
      const close: number = quotesClose ? content.indexOf(QUOTE_CLOSE, start) : -1;
      quotesClose = close !== -1;
      if (quotesClose) {
        let end = close + QUOTE_CLOSE.length;
        let reply: string | undefined;
        REPLY_OPEN.lastIndex = end;
        if (repliesClose && REPLY_OPEN.test(content)) {
          const replyStart = REPLY_OPEN.lastIndex;
          const replyClose = content.indexOf(REPLY_CLOSE, replyStart);
          repliesClose = replyClose !== -1;
          if (repliesClose) {
            reply = unguard(content.slice(replyStart, replyClose), 'reply') || undefined;
            end = replyClose + REPLY_CLOSE.length;
          }
        }
        block = { kind: 'quote', index: match.index, end, rawSource: match[1], snippet: unguard(content.slice(start, close), 'quote'), reply };
      }
    } else if (chipsClose) {
      if (nextClose < start) nextClose = content.indexOf(CHIP_CLOSE, start);
      const close = nextClose;
      chipsClose = close !== -1;
      if (chipsClose) {
        CHIP_FENCE.lastIndex = start;
        const fence = CHIP_FENCE.exec(content);
        const nextFence = fence ? (ends ??= nextFenceLines(content)).get(start) : undefined;
        const fenceClose = fence && nextFence !== undefined && content.startsWith(CHIP_CLOSE, nextFence + fence[1].length)
          ? nextFence - 1 : undefined;
        // An unfinished typed example cannot borrow an appended chip's
        // closer. A fenced chip still owns any examples inside its fence.
        if (fenceClose === undefined) {
          if (nextDetails < start) {
            const nested = content.indexOf('<details>\n<summary>', start);
            nextDetails = nested < 0 ? content.length : nested;
          }
          if (nextDetails < close) {
            if (fence && (nextFence === undefined || nextFence > nextDetails)) {
              yield { kind: 'unfinishedFence', index: start, end: CHIP_FENCE.lastIndex };
            }
            continue;
          }
        }
        const summary = match[2];
        block = fence && fenceClose !== undefined
          ? { kind: 'chip', index: match.index, end: fenceClose + fence[1].length + 1 + CHIP_CLOSE.length, summary, body: content.slice(CHIP_FENCE.lastIndex, fenceClose), fenced: true }
          : { kind: 'chip', index: match.index, end: close + CHIP_CLOSE.length, summary, body: content.slice(start, close), fenced: false };
      }
    }
    if (block) {
      yield block;
      open.lastIndex = block.end;
    }
  }
}

/** On the same line, a later quote's body may hold the backtick that would seem to close typed code. */
const LATER_QUOTE = /<quote source="[^"]*">.*?<\/quote>(?:\s*<reply>.*?<\/reply>)?/g;

/**
 * The blocks of `content`, leaving what a person typed as an example inside code.
 * Only the typed text can open code: a quote's own body may hold any backticks.
 */
function* blocksOutsideCode(content: string): Generator<Block> {
  let typed = '';
  let at = 0;
  let checks = 0;
  let mayContainCode = false;
  for (const block of allBlocks(content)) {
    const gap = content.slice(at, block.index);
    mayContainCode ||= /[`~]/.test(gap);
    const before = typed + gap;
    if (checks < MAX_CODE_CHECKS && mayContainCode) {
      checks += 1;
      const restOfLine = content.slice(block.end, block.end + MAX_CODE_LOOKAHEAD).split('\n', 1)[0].replace(LATER_QUOTE, '');
      if (mapOutsideCode(before + MARK + restOfLine, (prose) => prose.replace(MARK, '')).includes(MARK)) continue;
    }
    typed = before;
    at = block.end;
    // Ignore a stray fence in an unfinished example only in prose.
    // Inside code it can close the surrounding fence before the chips.
    if (block.kind !== 'unfinishedFence') yield block;
  }
}

/** `text` with each quote in it rewritten. Another block's body may hold what
 *  looks like a quote, which stays the text it is. */
export function rewriteQuoteBlocks(text: string, rewrite: (quote: QuoteContext) => string): string {
  let rewritten = '';
  let at = 0;
  for (const block of blocksOutsideCode(text)) {
    if (block.kind !== 'quote') continue;
    rewritten += text.slice(at, block.index) + rewrite({ kind: 'quote', snippet: block.snippet, reply: block.reply, from: quoteOrigin(block.rawSource, block.snippet) });
    at = block.end;
  }
  return rewritten + text.slice(at);
}

/** `text` with what the person typed rewritten, and each quote and chip left as it was sent. */
export function rewriteTyped(text: string, rewrite: (typed: string) => string): string {
  let rewritten = '';
  let at = 0;
  for (const block of blocksOutsideCode(text)) {
    rewritten += rewrite(text.slice(at, block.index)) + text.slice(block.index, block.end);
    at = block.end;
  }
  return rewritten + rewrite(text.slice(at));
}

/** Chip blocks trail the typed words. Count from the end so an example
 * pasted into those words cannot claim a returned attachment's receipt. */
export function sideChatBlocks(content: string) {
  return Array.from(allBlocks(content)).flatMap((block) =>
    block.kind === 'chip' && block.fenced && block.summary.startsWith('[Side chat · ')
      ? [{ index: block.index, end: block.end, label: block.summary.slice('[Side chat · '.length, -1), snippet: block.body }]
      : []);
}

export type SentPart =
  | { kind: 'text'; text: string }
  | { kind: 'context'; source?: string; body: string; reply?: string; chart?: boolean; sideChat?: boolean }
  | { kind: 'break' };

/** `[From agent response]` and `@notes.md (lines 3-3, 1 line)` as a reader wants them. */
export function contextSource(summary: string): string {
  return summary.replace(/^\[|\]$/g, '').replace(/^@/, '').replace(/\s\(lines? .*\)$/, '');
}

/** Only a file is worth naming beside its text; the rest came from this chat. */
const fileSource = (summary: string) => (summary.startsWith('@') ? contextSource(summary) : undefined);

/** A sent message read back, in the order it was composed. */
export function parseSentMessage(content: string): SentPart[] {
  const parts: SentPart[] = [];
  const pushBreak = () => {
    if (parts.length > 0 && parts.at(-1)!.kind !== 'break') parts.push({ kind: 'break' });
  };
  // A line break the user typed beside a chip is where the next row starts.
  const pushText = (raw: string) => {
    if (!raw.trim()) {
      if (raw.includes('\n')) pushBreak();
      return;
    }
    const startsLine = /^\s*\n/.test(raw);
    if (startsLine) pushBreak();
    // Beside a chip its gap goes. On a line of its own its indent is its meaning.
    const beside = !startsLine && parts.length > 0;
    const text = (beside ? raw.trimStart() : raw.replace(/^(?:[ \t]*\r?\n)+/, '')).trimEnd();
    parts.push({ kind: 'text', text });
    if (/\n\s*$/.test(raw)) pushBreak();
  };
  let at = 0;
  for (const block of blocksOutsideCode(content)) {
    pushText(content.slice(at, block.index));
    if (block.kind === 'quote') {
      parts.push({ kind: 'context', source: isFileSource(block.rawSource) ? contextSource(fromAttribute(block.rawSource)) : undefined, body: block.snippet, reply: block.reply });
    } else if (block.fenced && block.summary.startsWith('[Side chat · ')) {
      parts.push({ kind: 'context', source: block.summary.slice('[Side chat · '.length, -1), body: block.body, sideChat: true });
    } else if (block.fenced) {
      parts.push({ kind: 'context', source: fileSource(block.summary), body: block.body });
    } else {
      parts.push({ kind: 'context', source: contextSource(block.summary), body: block.body, chart: true });
    }
    at = block.end;
  }
  pushText(content.slice(at));
  if (parts.at(-1)?.kind === 'break') parts.pop();
  return parts;
}

const SIDE_CHAT_INTRO = 'Read these side chat turns for context with ';
export const sideChatReferencePrefix = (sideId: string, program: string = LA_AGENT_COMMAND) =>
  `${SIDE_CHAT_INTRO}${program} threads output ${sideId} `;

/** Saved and returned drafts can predate a CLI rename. Only rewrite the
 *  generated reference to this chat, leaving quoted exchanges intact. */
export function restoreSideReference(m: MentionedFile): MentionedFile {
  if (m.kind !== 'chip' || m.source !== 'side-chat' || !m.snippet.startsWith(SIDE_CHAT_INTRO)) return m;
  const program = m.snippet.slice(SIDE_CHAT_INTRO.length).split(' ', 1)[0];
  if (program === LA_AGENT_COMMAND || !/^[a-z][a-z0-9-]*$/.test(program)) return m;
  const prefix = sideChatReferencePrefix(m.sideId, program);
  if (!m.snippet.startsWith(prefix + '--from-turn ')) return m;
  return { ...m, snippet: sideChatReferencePrefix(m.sideId) + m.snippet.slice(prefix.length) };
}
