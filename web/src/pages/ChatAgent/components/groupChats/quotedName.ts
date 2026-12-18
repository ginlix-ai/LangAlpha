/** How a quote names its writer, and the quote a composer takes from a post. */
import { useContext } from 'react';
import { useTranslation } from 'react-i18next';
import type { DraftPostQuote } from '@/lib/composerDrafts';
import type { ThreadPost, ThreadPostAuthor } from '@/types/bots';
import { SharedThreadContext } from '../messageList/SharedThreadContext';

/** A writer as a quote names them, and whether it is the viewer's own bot. */
export function useQuotedName(author: ThreadPostAuthor | null): { name: string; ownBot: boolean; spoken: string } {
  const { t } = useTranslation();
  const view = useContext(SharedThreadContext);
  if (!author) return { name: t('bots:groupChat.quoteGone'), ownBot: false, spoken: t('bots:groupChat.quoteGone') };
  const me = view?.me.userId;
  if (author.kind === 'bot') {
    const name = author.bot_name || author.bot_handle || t('bots:threadPost.aBot');
    if (author.user_id === me) return { name, ownBot: true, spoken: `${name}, ${t('bots:threadPost.yourBot')}` };
    const owner = author.owner_name ?? view?.names[author.user_id] ?? null;
    const named = owner ? t('bots:groupChat.quoteBot', { name, owner }) : name;
    return { name: named, ownBot: false, spoken: named };
  }
  if (author.user_id === me) return { name: t('bots:groupChat.you'), ownBot: false, spoken: t('bots:groupChat.you') };
  const name = author.name ?? view?.names[author.user_id] ?? t('sharedWorkspace.someone');
  return { name, ownBot: false, spoken: name };
}

/** The quote a composer holds for `post`: the words given, or the whole of it. */
export function quoteOf(post: ThreadPost, words?: string | null): DraftPostQuote {
  const picked = words?.replace(/\s+/g, ' ').trim();
  const whole = !picked || picked === post.text.replace(/\s+/g, ' ').trim();
  const names = whole ? post.files?.map((f) => f.name) ?? [] : [];
  return { post_id: post.post_id, author: post.author, text: whole ? post.text : picked, whole, ...(names.length ? { file_names: names } : {}) };
}
