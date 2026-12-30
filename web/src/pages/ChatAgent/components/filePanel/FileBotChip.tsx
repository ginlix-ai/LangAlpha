import React from 'react';
import { ChevronDown, MessageSquare, UserRoundPlus } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { DropdownMenuLabel, DropdownMenuRadioGroup, DropdownMenuSeparator } from '@/components/ui/dropdown-menu';
import { toast } from '@/components/ui/use-toast';
import { useArtifactBinding } from '@/hooks/useArtifact';
import { targetFor } from '@/lib/artifactTarget';
import type { DestinationBot } from '@/types/api';
import { useWorkspaceFolders } from '../../contexts/WorkspaceContext';
import { listedBots, threadLabel, threadOf } from '../artifactComments/destinations';
import { useArtifactCommentSender } from '../artifactComments/sendContext';
import { useCommentDestinations } from '../artifactComments/useCommentDestinations';
import { useCommentStore } from '../viewers/html/comments/artifactCommentStore';
import { BotAvatar } from '../bots/BotAvatar';
import { DestinationMenu, DestinationRow } from '../viewers/html/comments/DestinationMenu';
import './FileBotChip.css';

/** The menu's row for a file with no assignment, where no bot takes its comments on its own. */
const UNASSIGNED = 'automatic';

/**
 * Which bot has the file, in its header, and the menu that assigns it: a
 * binding to that bot's own conversation, so the comments written on the file
 * from then on go there from any chat. A bot that handed off the work has it
 * without one. Nothing for a person with no bots, nor where the comments are
 * kept elsewhere (a group chat's). `bar` for the file's own page, whose
 * header is taller.
 */
export function FileBotChip({ workspaceId, path, bar = false }: {
  workspaceId: string;
  path: string;
  bar?: boolean;
}): React.ReactElement | null {
  const { t } = useTranslation();
  const target = targetFor('file', path, useWorkspaceFolders()?.rootDir);
  const owners = useCommentStore('file')?.drafts === null;
  const beside = threadOf(useArtifactCommentSender().beside);
  const { answer, artifactId, bots, holder } = useCommentDestinations(owners ? workspaceId : null, target);
  const { bind, unbind } = useArtifactBinding();
  if (!answer?.automatic || !artifactId || bots.length === 0) return null;

  const { automatic, creator, default: goes } = answer;
  // The thread it is bound to, or the bot's that handed it off; null where neither.
  const held = goes.rule === 'bound' || goes.rule === 'bot' ? goes.thread : null;
  const current = held?.thread_id ?? UNASSIGNED;

  const failed = { onError: () => toast({ description: t('filePanel:artifact.assignFailed'), variant: 'destructive' as const }) };
  // Saved whatever the file says now: a bot that has it without an assignment
  // gets one, so a change of the default setting leaves it there; a binding to
  // an archived chat can be let go; and a pick taken back while the first is
  // still being saved is the one that stands.
  const assign = (threadId: string, title?: string | null) => {
    if (threadId === UNASSIGNED) unbind.mutate(artifactId, failed);
    else bind.mutate({ workspaceId, target, threadId, title }, failed);
  };

  const tagOf = (bot: DestinationBot) => {
    if (bot.made) return t(bot.made === 'file' ? 'filePanel:artifact.botMade' : 'filePanel:artifact.botSent');
    return bot.thread_id === beside ? t('pageViewer:comments.besideTag') : null;
  };

  // Where they go when no bot has the file, then the threads it could be bound to.
  const others: { key: string; label: string }[] = [];
  if (automatic.rule !== 'bot') {
    const { rule } = automatic;
    others.push({
      key: UNASSIGNED,
      label: t(rule === 'creator' ? 'filePanel:artifact.toCreator' : rule === 'new' ? 'filePanel:artifact.toNew' : 'filePanel:artifact.toBeside'),
    });
  }
  if (creator?.usable && automatic.rule !== 'creator' && !bots.some((b) => b.made === 'file')) {
    others.push({ key: creator.thread_id, label: t('filePanel:artifact.toCreator') });
  }
  if (held && !holder && !others.some((o) => o.key === held.thread_id)) {
    others.push({ key: held.thread_id, label: threadLabel(t, held, beside) });
  }

  const name = holder ? t('filePanel:artifact.assignedTo', { bot: holder.name }) : t('filePanel:artifact.assignTitle');

  return (
    <DestinationMenu
      className="flex min-w-11"
      align="end"
      contentClassName="min-w-60 max-w-72"
      search={{
        artifactId,
        bots,
        current,
        onPick: (thread) => assign(thread.thread_id, thread.title),
        onPickBot: (bot) => assign(bot.thread_id),
      }}
      trigger={(
        <button
          type="button"
          className="file-bot-chip press tap-target"
          data-empty={!holder || undefined}
          data-bar={bar || undefined}
          title={name}
          aria-label={name}
        >
          {holder ? <BotAvatar name={holder.name} look={holder.avatar} size={18} /> : <UserRoundPlus className="h-3.5 w-3.5 shrink-0" aria-hidden />}
          <span className="file-bot-chip-name">{holder?.name ?? t('filePanel:artifact.assign')}</span>
          {holder && <ChevronDown className="file-bot-chip-more h-3 w-3 shrink-0" aria-hidden />}
        </button>
      )}
    >
      {(searchItem) => (
        <>
          <DropdownMenuLabel className="text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('filePanel:artifact.commentsGoToWhom')}
          </DropdownMenuLabel>
          <DropdownMenuRadioGroup value={current} onValueChange={(threadId) => assign(threadId)}>
            {listedBots(bots, [holder?.thread_id]).map((bot) => (
              <DestinationRow
                key={bot.bot_id}
                value={bot.thread_id}
                ticked={bot.thread_id === current}
                bot={bot}
                label={bot.name}
                tag={tagOf(bot)}
              />
            ))}
            <DropdownMenuSeparator />
            {others.map(({ key, label }) => (
              <DestinationRow key={key} value={key} ticked={key === current} icon={MessageSquare} label={label} />
            ))}
          </DropdownMenuRadioGroup>
          {searchItem}
        </>
      )}
    </DestinationMenu>
  );
}
