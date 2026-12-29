import { heldInDraft, spellOutMentions, tokenMentions } from './chat-input.draftTokens';
import type { TokenMention } from './chat-input.types';
import { sentMessageForCopy } from '@/pages/ChatAgent/components/messageList/sentMessage';
import { mentionsOf } from '@/lib/composerDrafts/store';

/** What only the app's own fields read: a draft's words, and what its tokens stand for. */
const DRAFT_TYPE = 'application/x-langalpha-draft';

/**
 * Copies part of a draft. A token only reads as what it stands for, so on its
 * own it would paste as blank room and a title, or as another thread of that
 * title. Anything but the app's own fields gets it as a sent message copies.
 * False with no token in it, which the browser copies as any text.
 */
export function copyDraft(data: DataTransfer, text: string, held: readonly TokenMention[]): boolean {
  const mentions = tokenMentions(heldInDraft([...held], text));
  if (mentions.length === 0) return false;
  data.setData(DRAFT_TYPE, JSON.stringify({ text, mentions }));
  data.setData('text/plain', sentMessageForCopy(spellOutMentions(text, mentions)));
  return true;
}

/** What `copyDraft` copied, null for any other copy. Any page can write the type, so it is read as
 *  unknown. A token in `text` that no mention answers for is dropped as the message goes out (`spellOutMentions`). */
export function pastedDraft(data: DataTransfer): { text: string; mentions: TokenMention[] } | null {
  const raw = data.getData(DRAFT_TYPE);
  if (!raw) return null;
  try {
    const { text, mentions } = JSON.parse(raw) as { text?: unknown; mentions?: unknown };
    return typeof text === 'string' && Array.isArray(mentions) ? { text, mentions: tokenMentions(mentionsOf(mentions)) } : null;
  } catch {
    return null;
  }
}
