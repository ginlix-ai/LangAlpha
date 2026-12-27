/**
 * Where a comment goes when its words call no bot: "Goes to Kit", with
 * "Comment only" to keep it among people, or back. Words that call bots
 * decide for themselves ("Goes to Kit and Rex"), so the switch goes while
 * they do, another person's named with its owner ("Kit (Bo)") and a
 * workspace's with its workspace ("Sage (Research)"). Shared by the
 * chat's comment box and a spot's.
 */
import { useTranslation } from 'react-i18next';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import { useLocale } from '@/hooks/useLocale';
import { formatList } from '@/lib/format';
import { cn } from '@/lib/utils';

export function GoesToLine({ id, answersTo, toBots, called, onToggle, className }: {
  id: string;
  /** The bot the chain answers to. */
  answersTo: MentionBot;
  /** Where the words go now: the bots they call, the chain's, or none. */
  toBots: readonly MentionBot[];
  /** The words call a bot by name. */
  called: boolean;
  onToggle: () => void;
  className?: string;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const goes = toBots.length > 0;
  // Another person's bot is named with its owner, whose credits it runs on;
  // a workspace's with its workspace, as its posts name it.
  const named = (bot: MentionBot) => {
    if (bot.yours) return bot.name;
    const owner = bot.homeWorkspace?.name || bot.ownerName || t('sharedWorkspace.someone');
    return t('bots:groupChat.botOf', { name: bot.name, owner });
  };
  return (
    <div className={cn('flex min-w-0 items-baseline gap-2 text-xs text-(--color-text-tertiary)', className)} data-testid="comment-goes-to">
      <span id={id} className="min-w-0 truncate">
        {goes ? t('bots:groupChat.goesTo', { name: formatList(toBots.map(named), locale) }) : t('bots:groupChat.goesToNobody', { name: answersTo.name })}
      </span>
      {!called && (
        <button
          type="button"
          onClick={onToggle}
          className="tap-target shrink-0 rounded-sm font-medium text-(--color-text-secondary) underline-offset-2 hover:text-(--color-text-primary) hover:underline"
        >
          {goes ? t('bots:groupChat.commentOnly') : t('bots:groupChat.sendToBot', { name: answersTo.name })}
        </button>
      )}
    </div>
  );
}
