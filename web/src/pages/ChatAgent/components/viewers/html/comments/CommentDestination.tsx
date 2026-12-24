import React from 'react';
import { ChevronDown, MessageSquare, Pin, PinOff, type LucideIcon } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { SkeletonBar } from '@/components/ui/skeleton';
import {
  DropdownMenuItem,
  DropdownMenuRadioGroup,
  DropdownMenuSeparator,
} from '@/components/ui/dropdown-menu';
import { listedBots, threadOf, type DestinationChoice } from '../../../artifactComments/destinations';
import type { DestinationSearch, DestinationStatus } from '../../../artifactComments/useCommentDestinations';
import { useFocusWords } from './fieldFocus';
import { BotAvatar } from '../../../bots/BotAvatar';
import { DestinationMenu, DestinationRow, RowIcon } from './DestinationMenu';

export interface CommentDestinationProps {
  choices: readonly DestinationChoice[];
  status: DestinationStatus;
  onPick: (choice: DestinationChoice) => void;
  /**
   * Send all this file's comments one way from now on: to the bot picked for
   * this comment (`bot` its name), or to the thread beside. Absent where they
   * already go there, or there is none.
   */
  keep?: { bot: string | null; run: () => void } | null;
  /** Stop sending them all to that bot (`bot` its name) or thread. Absent where nothing is bound, or the file's header unbinds it. */
  release?: { bot: string | null; run: () => void } | null;
  /** "Another chat…". Absent where the surface does not offer it. */
  search?: DestinationSearch | null;
}

/**
 * The "To:" line of a comment for the agent: the thread it goes to, opening
 * onto the others it could, bots first. Keeping a pick makes it the default
 * for every comment after this one.
 */
export function CommentDestination({ choices, status, onPick, keep, release, search }: CommentDestinationProps): React.ReactElement | null {
  const { t } = useTranslation();
  const focusWords = useFocusWords();
  // A note needs no chat, so it saves as ever; only sending waits on this.
  if (status.kind === 'loading') return null;
  if (status.kind === 'failed') {
    return (
      <div className="flex min-w-0 items-center gap-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }} role="status">
        <span className="shrink-0">{t('pageViewer:comments.to')}</span>
        <span className="min-w-0 truncate px-1">{t('pageViewer:comments.otherChatFailed')}</span>
        <button
          type="button"
          className="page-comment-to shrink-0 rounded-sm px-1 py-0.5 font-medium"
          style={{ color: 'var(--color-text-secondary)' }}
          onClick={status.retry}
        >
          {t('pageViewer:comments.destinationsRetry')}
        </button>
      </div>
    );
  }
  // While a chat picked outside the menu is checked, the line waits rather
  // than naming the default it may not be.
  const checking = status.kind === 'checking';
  const current = (status.kind === 'ready' && choices.find((c) => c.key === status.selected)) || choices[0];
  const more = choices.length > 1 || !!keep || !!release || !!search;

  const bots = listedBots(choices.flatMap((c) => c.bot ?? []), [threadOf(choices[0].target), threadOf(current.target)]);
  const listed = bots.flatMap((bot) => choices.find((c) => c.bot === bot) ?? []);
  const others = choices.filter((c) => !c.bot);
  const row = (choice: DestinationChoice) => (
    <DestinationRow
      key={choice.key}
      value={choice.key}
      ticked={choice.key === current.key}
      bot={choice.bot}
      icon={listed.length > 0 ? MessageSquare : undefined}
      label={choice.label}
      tag={choice.tag ?? (choice.isDefault ? t('pageViewer:comments.defaultTag') : null)}
    />
  );

  const action = (Icon: LucideIcon, label: string, run: () => void) => (
    <DropdownMenuItem onSelect={run} title={label}>
      {listed.length > 0 ? (
        <>
          <span className="w-3.5 shrink-0" aria-hidden />
          <RowIcon icon={Icon} />
        </>
      ) : <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden />}
      <span className="min-w-0 truncate">{label}</span>
    </DropdownMenuItem>
  );

  return (
    <DestinationMenu
      className="flex min-w-0 items-center gap-1 text-xs"
      style={{ color: 'var(--color-text-tertiary)' }}
      contentClassName="min-w-48 max-w-72"
      lead={<span className="shrink-0">{t('pageViewer:comments.to')}</span>}
      search={search}
      onPicked={focusWords ?? undefined}
      trigger={(
        <button
          type="button"
          className="page-comment-to inline-flex min-w-0 items-center gap-0.5 rounded-sm px-1 py-0.5"
          disabled={!more || checking}
          aria-label={checking ? t('common.loading') : t('pageViewer:comments.toLabel', { thread: current.label })}
          aria-busy={checking || undefined}
        >
          {checking
            ? <SkeletonBar className="w-28" />
            : (
              <>
                {current.bot && <span className="mr-0.5 inline-flex shrink-0"><BotAvatar name={current.bot.name} look={current.bot.avatar} size={16} /></span>}
                <span className="truncate font-medium" style={{ color: 'var(--color-text-secondary)' }}>{current.label}</span>
              </>
            )}
          {more && <ChevronDown className="h-3 w-3 shrink-0" aria-hidden />}
        </button>
      )}
    >
      {(searchItem) => (
        <>
          <DropdownMenuRadioGroup
            value={current.key}
            onValueChange={(key) => {
              const choice = choices.find((c) => c.key === key);
              if (choice) onPick(choice);
            }}
          >
            {listed.map(row)}
            {listed.length > 0 && others.length > 0 && <DropdownMenuSeparator />}
            {others.map(row)}
          </DropdownMenuRadioGroup>
          {searchItem && others.length === 0 && <DropdownMenuSeparator />}
          {searchItem}
          {(keep || release) && <DropdownMenuSeparator />}
          {keep && action(Pin, keep.bot ? t('pageViewer:comments.assignTo', { bot: keep.bot }) : t('pageViewer:comments.bindHere'), keep.run)}
          {release && action(PinOff, release.bot ? t('pageViewer:comments.unassign', { bot: release.bot }) : t('filePanel:artifact.unbind'), release.run)}
        </>
      )}
    </DestinationMenu>
  );
}
