/**
 * The two places the Bots panel opens from. In a group chat: every bot that
 * can be called there, those added to it apart from those in every chat, the
 * person's own with where each is, and the field adds one to this chat. On the workspace's page: the
 * person's own bots there, and the field adds one to the whole workspace.
 * Neither shows while the workspace keeps members' bots out.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { apiErrorDetailMessage } from '@/api/errors';
import { useChatBots, useMyBotPlaces, usePlaceBot, type PlaceBot } from '@/hooks/useBotSeats';
import { useBotOwnerFaces } from '@/hooks/useBotOwnerFaces';
import type { BotOwnerFace } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import type { SeatedBot } from '@/types/bots';
import { BotsPanel, type AddableBot, type PanelBot, type PanelPlace } from './BotsPanel';

const CHAT_OPTIONS: readonly PanelPlace[] = ['chat', 'workspace', 'out'];
const WHOLE_OPTIONS: readonly PanelPlace[] = ['workspace', 'out'];
const CHATS_OPTIONS: readonly PanelPlace[] = ['chats', 'workspace', 'out'];

/** Moves the person's bots and words what failed, for the panel to say. */
function usePanelMoves() {
  const { t } = useTranslation();
  const place = usePlaceBot();
  const [failure, setFailure] = useState<string | null>(null);
  const run = (move: PlaceBot, name: string, adding: boolean) => {
    setFailure(null);
    place.mutate(move, {
      onError: (err) => setFailure(apiErrorDetailMessage(err, t)
        ?? t(adding ? 'workspaces:sharedWorkspace.bots.addFailed' : 'workspaces:sharedWorkspace.bots.moveFailed', { name })),
    });
  };
  return { run, failure, busyId: place.isPending ? place.variables?.botId ?? null : null };
}

/** One of the bots a chat can call, as its panel lists it, badged with its
 *  owner's picture (`face`), since the chat holds more than one person's. */
function chatRow(bot: SeatedBot, face: BotOwnerFace | undefined): PanelBot {
  return {
    bot_id: bot.bot_id,
    name: bot.name,
    handle: bot.handle,
    mine: bot.mine,
    ownerName: bot.owner.name,
    owner: face ?? { name: bot.owner.name, avatarUrl: null },
    place: bot.place === 'workspace' ? 'workspace' : 'chat',
    options: CHAT_OPTIONS,
    avatar: bot.avatar,
  };
}

const BUTTON = 'tap-target flex shrink-0 text-(--color-text-primary) items-center gap-1 rounded-md px-1.5 py-0.5 font-medium transition-colors hover:bg-(--color-border-muted) data-[state=open]:bg-(--color-border-muted) focus-visible:ring-2 focus-visible:ring-ring';

/** "Bots N" in a group chat's header. N counts the bots added to this chat;
 *  those in every chat of the workspace are listed in the panel, apart.
 *  Absent when the person would find nothing in it. */
export function ChatBotsButton({ workspaceId, threadId }: { workspaceId: string | null | undefined; threadId: string | null | undefined }) {
  const { t } = useTranslation();
  const chat = useChatBots(workspaceId, threadId, { shared: true });
  const moves = usePanelMoves();
  const faces = useBotOwnerFaces();
  // A field only for someone who has bots to bring.
  const canAdd = chat.access.act && chat.switchOn && chat.ownCount > 0;
  if (!workspaceId || !threadId || !chat.switchOn || chat.isPending) return null;
  if (!chat.here.length && !(canAdd && chat.others.length)) return null;
  // The person's own first, each by name, so a row stays put as it moves.
  const rows = chat.here.map((bot) => chatRow(bot, faces.get(bot.owner.user_id))).sort((a, b) => Number(b.mine) - Number(a.mine) || a.name.localeCompare(b.name));
  const move = (bot: PanelBot, place: PanelPlace) => {
    // Out of the whole workspace for a bot that is in all of it: out of this
    // chat alone would leave it here.
    const target: PlaceBot = place === 'workspace'
      ? { botId: bot.bot_id, workspaceId, place: 'workspace' }
      : place === 'chat'
        ? { botId: bot.bot_id, workspaceId, place: 'chat', threadId }
        : { botId: bot.bot_id, workspaceId, place: 'out', threadId: bot.place === 'workspace' ? null : threadId };
    moves.run(target, bot.name, false);
  };
  return (
    <BotsPanel
      count={rows.filter((bot) => bot.place !== 'workspace').length}
      buttonClassName={BUTTON}
      title={t('workspaces:sharedWorkspace.bots.chatTitle')}
      split
      bots={rows}
      addable={canAdd ? chat.others : null}
      empty={t('workspaces:sharedWorkspace.bots.emptyChat')}
      busyId={moves.busyId}
      failure={moves.failure}
      loadFailed={chat.isError}
      onRetry={chat.refetch}
      onAdd={(bot: AddableBot) => moves.run({ botId: bot.bot_id, workspaceId, place: 'chat', threadId }, bot.name, true)}
      onMove={move}
    />
  );
}

/** "Bots N" with the group chats on a shared workspace's page: the
 *  person's own bots there. Only for someone who may bring bots, while the
 *  workspace lets them. */
export function WorkspaceBotsButton({ workspaceId, className }: { workspaceId: string; className?: string }) {
  const { t } = useTranslation();
  const mine = useMyBotPlaces(workspaceId);
  const moves = usePanelMoves();
  if (!mine.allowed || mine.isPending || !mine.bots.length) return null;
  const rows: PanelBot[] = [];
  const addable: AddableBot[] = [];
  for (const { bot, place, seat } of mine.bots) {
    if (place === 'out') {
      addable.push(bot);
      continue;
    }
    const whole = place === 'workspace';
    rows.push({
      bot_id: bot.bot_id,
      name: bot.name,
      handle: bot.handle,
      mine: true,
      ownerName: null,
      place: whole ? 'workspace' : 'chats',
      options: whole ? WHOLE_OPTIONS : CHATS_OPTIONS,
      chatCount: seat?.chats.length ?? 0,
      avatar: bot.settings?.avatar,
    });
  }
  rows.sort((a, b) => a.name.localeCompare(b.name));
  return (
    <BotsPanel
      count={rows.length}
      align="center"
      buttonClassName={`tap-target inline-flex items-center gap-1.5 rounded-full border border-(--color-border-muted) text-(--color-text-secondary) px-2.5 py-1 text-xs font-medium press hover:bg-(--color-bg-hover) data-[state=open]:bg-(--color-bg-hover) focus-visible:ring-2 focus-visible:ring-ring ${className ?? ''}`}
      title={t('workspaces:sharedWorkspace.bots.workspaceTitle')}
      bots={rows}
      addable={addable}
      empty={t('workspaces:sharedWorkspace.bots.emptyWorkspace')}
      busyId={moves.busyId}
      failure={moves.failure}
      // Hidden until the person's bots are read: nothing to retry here.
      loadFailed={false}
      onRetry={() => undefined}
      onAdd={(bot) => moves.run({ botId: bot.bot_id, workspaceId, place: 'workspace' }, bot.name, true)}
      onMove={(bot, place) => {
        if (place === 'chats') return;
        moves.run(place === 'out'
          ? { botId: bot.bot_id, workspaceId, place: 'out' }
          : { botId: bot.bot_id, workspaceId, place: 'workspace' }, bot.name, false);
      }}
    />
  );
}
