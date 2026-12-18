/**
 * The line a sent quote draws over its message: a reply arrow, the writer's
 * name where the view names one, then the words as far as they fit. A group
 * chat's posts and a bot's own chat both draw their quotes through it, so it
 * lives apart from either and the chat's first load carries no group chat
 * module for it.
 */
import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Reply } from 'lucide-react';
import { cn } from '@/lib/utils';
import './quoteLine.css';

/** The quoted words on one run, or `files` (what a message of files alone
 *  reads as) when there are none. */
export function QuoteWords({ text, files }: { text: string; files?: ReactNode }) {
  const words = text.replace(/\s+/g, ' ').trim();
  const className = 'post-quote-text font-content';
  if (words || !files) return <span className={className}>{words}</span>;
  return <span className={className} data-testid="post-quote-files">{files}</span>;
}

/** With `onOpen` the line is a button to the original. */
export function QuoteLine({ name, ownBot = false, spoken, text, files, onOpen }: {
  name: string | null;
  /** The viewer's own bot, named in full ink. */
  ownBot?: boolean;
  /** The name as a screen reader says it, for the button's label. */
  spoken?: string;
  text: string;
  files?: ReactNode;
  onOpen?: () => void;
}) {
  const { t } = useTranslation();
  const body = (
    <>
      <Reply aria-hidden className="post-quote-arrow" />
      {name !== null && <span className={cn('post-quote-name', ownBot && 'post-quote-name--own-bot')} data-testid="post-quote-name">{name}</span>}
      <QuoteWords text={text} files={files} />
    </>
  );
  if (!onOpen) return <div className="post-quote" data-testid="post-quote">{body}</div>;
  return (
    <button
      type="button"
      className="post-quote post-quote--link"
      // Unnamed, the button reads as the words it holds.
      aria-label={name !== null ? t('bots:groupChat.quoteGoTo', { name: spoken ?? name }) : undefined}
      onClick={onOpen}
      data-testid="post-quote"
    >
      {body}
    </button>
  );
}
