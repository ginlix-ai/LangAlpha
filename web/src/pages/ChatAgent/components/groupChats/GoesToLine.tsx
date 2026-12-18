/**
 * Where a comment goes when its words call no bot: "Goes to Kit", with
 * "Comment only" to keep it among people, or back. Words that call a bot
 * decide for themselves, so the switch goes while they do. Shared by the
 * chat's comment box and a spot's.
 */
import { useTranslation } from 'react-i18next';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import { cn } from '@/lib/utils';

export function GoesToLine({ id, answersTo, toBot, called, onToggle, className }: {
  id: string;
  /** The bot the chain answers to. */
  answersTo: MentionBot;
  /** Where the words go now: a bot they call, the chain's, or none. */
  toBot: MentionBot | null;
  /** The words call a bot by name. */
  called: boolean;
  onToggle: () => void;
  className?: string;
}) {
  const { t } = useTranslation();
  return (
    <div className={cn('flex min-w-0 items-baseline gap-2 text-xs text-(--color-text-tertiary)', className)} data-testid="comment-goes-to">
      <span id={id} className="min-w-0 truncate">
        {toBot ? t('bots:groupChat.goesTo', { name: toBot.name }) : t('bots:groupChat.goesToNobody', { name: answersTo.name })}
      </span>
      {!called && (
        <button
          type="button"
          onClick={onToggle}
          className="tap-target shrink-0 rounded-sm font-medium text-(--color-text-secondary) underline-offset-2 hover:text-(--color-text-primary) hover:underline"
        >
          {toBot ? t('bots:groupChat.commentOnly') : t('bots:groupChat.sendToBot', { name: answersTo.name })}
        </button>
      )}
    </div>
  );
}
