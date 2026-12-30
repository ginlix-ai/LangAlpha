import { rewriteThreadLinks } from '@/components/ui/chat-input.threadMentions';
import { WIDE_CHAR } from '@/components/ui/chat-input.tokens';
import { parseSentMessage } from '@/components/ui/chat-input.wire';
import { ADDRESS, mapOutsideCode, splitLines } from '../../utils/markdownSegments';
import { DRAFT_TOKEN_TAG } from '../markdown/draftTokenContext';

/** A sent message as a line of words: what the user said, each thread they named by
 *  its title, else what they quoted. */
export function sentMessageWords(content: string): string {
  const parts = parseSentMessage(content);
  const said = parts.flatMap((part) => {
    if (part.kind === 'text') return [part.text];
    return part.kind === 'context' && part.reply ? [part.reply] : [];
  });
  if (said.length > 0) return rewriteThreadLinks(said.join(' '), (thread) => thread.title);
  const first = parts.find((part) => part.kind === 'context');
  if (first?.kind !== 'context') return content;
  return first.chart || first.sideChat ? first.source ?? '' : first.body;
}

/** A thread as lists name it: its title, else the words of its first message. */
export function threadName(thread: { title?: string | null; first_query_content?: string | null } | undefined): string {
  if (!thread) return '';
  return thread.title || sentMessageWords(thread.first_query_content ?? '');
}

/** A sent message for the clipboard: its words as typed, what it quoted as markdown quotes. */
export function sentMessageForCopy(content: string): string {
  const parts = parseSentMessage(content);
  if (!parts.some((part) => part.kind === 'context')) return content;
  return parts.flatMap((part) => {
    if (part.kind === 'break') return [];
    if (part.kind === 'text') return [part.text];
    if (part.chart) return [part.source ?? ''];
    const quoted = part.body.split('\n').map((line) => `> ${line}`).join('\n');
    return [part.reply ? `${quoted}\n\n${part.reply}` : quoted];
  }).join('\n\n');
}

const SKILL_TOKENS = /^(?:\/[\w.-]+(?=\s|$)\s*)+/;
/** An `@` word after a space, an open bracket, or a character of a script that puts no space between words, outside an address. */
const AT_TOKEN = new RegExp(`${ADDRESS}|(^|\\s|\\(|${WIDE_CHAR.source})(@[\\w./#:!-]*[\\w/-])`, 'g');

/** Four spaces or a tab begins a code block, in which no markup is markup. */
const INDENTED = /^(?: {4}|\t)/;

const mark = (token: string) => `<${DRAFT_TOKEN_TAG}>${token}</${DRAFT_TOKEN_TAG}>`;

/**
 * Tints `/skill` and `@file` as the draft did. A slash counts only where a
 * command goes, at the very start: anywhere else it is as likely to be a path.
 * Nothing in a code span or fence is touched.
 */
export function markDraftTokens(text: string): string {
  const skills = SKILL_TOKENS.exec(text)?.[0] ?? '';
  const rest = mapOutsideCode(text.slice(skills.length), (prose) => splitLines(prose)
    .map((line) => (INDENTED.test(line) ? line : line.replace(AT_TOKEN, (found, lead?: string, token?: string) => (token ? `${lead}${mark(token)}` : found))))
    .join(''));
  return skills.replace(/\/[\w.-]+/g, mark) + rest;
}
