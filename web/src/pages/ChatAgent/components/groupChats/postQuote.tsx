/**
 * A quote in a group chat: a message, or words of it, that a reply in the
 * same place answers. One line, the writer's name and then the words as far
 * as they fit: outlined, over the sent message's bubble, where pressing it
 * goes to the original, and over the composer's words while it is written.
 * A reply arrow before the name marks it; its edge is the same all round.
 *
 * A message of files alone reads as their names after a paperclip.
 *
 * A bot is named as the chat names it: the viewer's own by its name alone, in
 * full ink, and anyone else's with its owner ("Ada, Bo Bell's bot").
 */
import { useTranslation } from 'react-i18next';
import { Paperclip, Reply, X } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import type { DraftPostQuote } from '@/lib/composerDrafts';
import { cn } from '@/lib/utils';
import type { ThreadPostQuote } from '@/types/bots';
import { QuoteLine, QuoteWords } from '../quoteLine/QuoteLine';
import { fileNamesLine } from '../threadPosts/postFileLinks';
import { useQuotedName } from './quotedName';
import './postQuote.css';

/** What a message of files alone reads as: their names after a paperclip. */
function FileNames({ names }: { names: readonly string[] }) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <>
      <Paperclip aria-hidden className="me-1 inline h-3 w-3 align-[-0.125em]" />
      {fileNamesLine(names, names.length, t, locale)}
    </>
  );
}

const filesOf = (names: readonly string[] | undefined) => (names?.length ? <FileNames names={names} /> : undefined);

/** A sent message's quote, over its bubble. Pressing it goes to the
 *  original; a quote whose original is gone is not pressable. */
export function SentQuote({ quote, onOpen }: {
  quote: ThreadPostQuote;
  onOpen?: (postId: string) => void;
}) {
  const { name, ownBot, spoken } = useQuotedName(quote.author);
  const target = quote.post_id;
  return (
    <QuoteLine
      name={name}
      ownBot={ownBot}
      spoken={spoken}
      text={quote.text}
      files={filesOf(quote.file_names)}
      onOpen={target && onOpen ? () => onOpen(target) : undefined}
    />
  );
}

/** The composer's quote, over its words, with an x to drop it. */
export function ComposerQuote({ quote, onRemove }: { quote: DraftPostQuote; onRemove: () => void }) {
  const { t } = useTranslation();
  const { name, ownBot, spoken } = useQuotedName(quote.author);
  return (
    <div className="post-quote post-quote--composer" data-testid="composer-quote" aria-label={t('bots:groupChat.quoting', { name: spoken })} role="group">
      <Reply aria-hidden className="post-quote-arrow" />
      <span className={cn('post-quote-name', ownBot && 'post-quote-name--own-bot')}>{name}</span>
      <QuoteWords text={quote.text} files={filesOf(quote.file_names)} />
      <button
        type="button"
        onClick={onRemove}
        className="tap-target ms-auto shrink-0 rounded-md p-1 text-(--color-icon-muted) transition-colors hover:bg-(--color-bg-hover) hover:text-(--color-text-primary)"
        title={t('bots:groupChat.quoteRemove')}
        aria-label={t('bots:groupChat.quoteRemove')}
        data-testid="composer-quote-remove"
      >
        <X className="h-4 w-4" />
      </button>
    </div>
  );
}
