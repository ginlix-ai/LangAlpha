import type { Ref } from 'react';
import { useTranslation } from 'react-i18next';
import { motion, useIsPresent } from '@/lib/framer';
import { cn } from '@/lib/utils';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import { OwnedBotAvatar } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import { MENU_PRESENCE } from './chat-input.helpers';
import { unavailableKey } from '@/pages/ChatAgent/components/threadPosts/botUnavailable';
import { botToken, CALLS_MAX, type BotMenu, type BotRow } from './chat-input.botMentions';

/** The `@` menu of a group chat's composer: the bots in this chat, then the
 *  person's others. Presentation only; `useBotMentions` runs it. Inert while
 *  it closes, as the file menu is (`MentionAutocompleteList`). */
export function BotMentionList({ listRef, menu, activeIndex, onSelect, onHover, inFlow = false }: {
  listRef: Ref<HTMLDivElement>;
  menu: BotMenu;
  /** Index over the bots in this chat, then the person's others. */
  activeIndex: number;
  onSelect: (idx: number) => void;
  onHover: (idx: number) => void;
  /** Takes room above the field rather than floating over what is above it,
   *  for a box that clips what leaves it (a comment's card). */
  inFlow?: boolean;
}) {
  const { t } = useTranslation();
  const present = useIsPresent();
  const { here, others, moreOf } = menu;
  const group = (label: string, rows: readonly BotRow[], from: number) => rows.length > 0 && (
    <div role="group" aria-label={label}>
      <div className="mention-autocomplete-group" aria-hidden>{label}</div>
      {rows.map((row, at) => {
        const idx = from + at;
        return <BotItem key={row.bot.bot_id} row={row} active={idx === activeIndex} onSelect={() => onSelect(idx)} onHover={() => onHover(idx)} />;
      })}
    </div>
  );
  return (
    <motion.div
      data-slot="menu"
      className={cn('mention-autocomplete mention-autocomplete-bots', inFlow && 'mention-autocomplete-in-flow')}
      ref={listRef}
      inert={!present}
      {...MENU_PRESENCE}
    >
      {group(t('chatView:chat.mention.inThisChat'), here, 0)}
      {group(t('chatView:chat.mention.otherBots'), others, here.length)}
      {moreOf !== null && <div className="mention-autocomplete-more">{t('chatView:chat.mention.keepTyping', { count: moreOf })}</div>}
      {here.length + others.length === 0 && <div className="mention-autocomplete-empty">{t('chatView:chat.mention.noBots')}</div>}
    </motion.div>
  );
}

/** A bot in the menu: its name and handle, and at the end why it cannot be
 *  picked, that it joins the chat, or for a workspace's bot the workspace it
 *  lives in. Its badge says whose it is, which tells it from a teammate's. */
function BotItem({ row, active, onSelect, onHover }: {
  row: BotRow;
  active: boolean;
  onSelect: () => void;
  onHover: () => void;
}) {
  const { t } = useTranslation();
  const { bot, blocked } = row;
  const workspace = bot.homeWorkspace?.name || bot.ownerName || t('sharedWorkspace.someone');
  const note = blocked === 'others'
    ? t(bot.deniedBy ? `chatView:chat.mention.ruleNotLetting.${bot.deniedBy}` : 'chatView:chat.mention.ownerNotLetting')
    : blocked === 'unavailable' ? t(unavailableKey(bot.unavailable), { workspace })
      : blocked === 'callsFull' ? t('chatView:chat.mention.callsFull', { max: CALLS_MAX })
        : bot.joins ? t('chatView:chat.mention.joinsOnSend')
          : bot.kind === 'workspace' ? t('bots:threadPost.inWorkspace', { workspace }) : null;
  return (
    <div
      data-slot="menu-item"
      aria-disabled={blocked !== null || undefined}
      className={cn('mention-autocomplete-item', active && blocked === null && 'is-active', blocked !== null && 'is-blocked')}
      onMouseDown={(e) => { e.preventDefault(); if (blocked === null) onSelect(); }}
      onMouseMove={() => { if (blocked === null) onHover(); }}
    >
      {bot.owner || bot.yours
        ? <OwnedBotAvatar name={bot.name} owner={bot.owner ?? null} mine={!!bot.yours} size={22} look={bot.avatar} />
        : <BotAvatar name={bot.name} size={20} look={bot.avatar} />}
      <span className="bot-name">
        <span className="file-name">{bot.name}</span>
        <span className="bot-handle">{botToken(bot)}</span>
        {bot.yours && <span className="sr-only">{t('bots:threadPost.yourBot')}</span>}
      </span>
      {note && <span className="file-path" data-testid="bot-mention-note" title={note}>{note}</span>}
    </div>
  );
}
