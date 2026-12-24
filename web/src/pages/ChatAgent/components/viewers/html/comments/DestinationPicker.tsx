import React, { useState } from 'react';
import { Check, House, MessageSquare } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Collection, Header, Menu, MenuItem, MenuSection, type Key } from 'react-aria-components';
import { Autocomplete, SearchField } from '@/components/ui/aria-search-field';
import { MENU_ROW, MENU_SECTION } from '@/components/ui/chat-input.composerPopover';
import { useDestinationThreads } from '@/hooks/useArtifact';
import { useDebouncedValue } from '@/lib/useDebouncedValue';
import type { DestinationBot, DestinationThread } from '@/types/api';
import { BotAvatar } from '../../../bots/BotAvatar';

/** How long the search rests before it asks the server, so typing a title sends one read. */
const SEARCH_REST_MS = 250;

/** Where a chat is, as the picker says it under its title: Home's are the Chief of Staff's. */
function threadPlace(t: (key: string) => string, thread: DestinationThread): string {
  if (thread.home) return t('agents.chiefOfStaff');
  return thread.workspace_name?.trim() || t('pageViewer:comments.otherChatNoWorkspace');
}

/**
 * "Another chat…": a search over every bot and chat a comment on the record
 * could go to, across the owner's workspaces and Home, newest activity first.
 * Mounted while open, so it starts empty each time; the bots are all here
 * already, the server matches a chat's title, and the last answer stays up
 * while the next is read.
 */
export function DestinationPicker({ artifactId, bots, current, onPick, onPickBot }: {
  artifactId: string;
  bots: readonly DestinationBot[];
  /** The conversation comments go to now, marked in the list. */
  current: string | null;
  onPick: (thread: DestinationThread) => void;
  onPickBot: (bot: DestinationBot) => void;
}): React.ReactElement {
  const { t } = useTranslation();
  const [query, setQuery] = useState('');
  const asked = useDebouncedValue(query.trim(), SEARCH_REST_MS);
  const { data, isPending, isError } = useDestinationThreads(artifactId, asked);
  // A bot's conversation is listed as the bot.
  const threads = (data ?? []).filter((thread) => !bots.some((b) => b.thread_id === thread.thread_id));
  const named = query.trim().toLowerCase();
  // The one that has it comes first, so the list opens on it.
  const inOrder = [...bots.filter((b) => b.thread_id === current), ...bots.filter((b) => b.thread_id !== current)];
  const found = named ? inOrder.filter((b) => b.name.toLowerCase().includes(named)) : inOrder;
  const pick = (key: Key) => {
    const bot = bots.find((b) => b.thread_id === key);
    if (bot) {
      onPickBot(bot);
      return;
    }
    const thread = threads.find((th) => th.thread_id === key);
    if (thread) onPick(thread);
  };
  const empty = isError
    ? t('pageViewer:comments.otherChatFailed')
    : isPending
      ? t('common.loading')
      : asked
        ? t(bots.length > 0 ? 'pageViewer:comments.otherBotOrChatNoMatch' : 'pageViewer:comments.otherChatNoMatch', { query: asked })
        : t('pageViewer:comments.otherChatNone');
  const label = t(bots.length > 0 ? 'pageViewer:comments.otherBotOrChatSearch' : 'pageViewer:comments.otherChatSearch');
  const mark = (threadId: string) => threadId === current && (
    <Check aria-hidden className="ml-auto h-3.5 w-3.5 flex-none text-(--color-text-secondary)" />
  );
  const heading = 'px-2 pb-1 pt-1.5 text-[11px] text-(--color-text-tertiary)';

  return (
    <Autocomplete inputValue={query} onInputChange={setQuery}>
      <SearchField
        aria-label={label}
        placeholder={label}
        autoFocus
      />
      <Menu
        aria-label={t('pageViewer:comments.otherChatList')}
        onAction={pick}
        className="max-h-64 min-h-0 overflow-y-auto p-1 outline-hidden"
        renderEmptyState={() => (
          <p className="px-3 py-4 text-center text-[0.8125rem] text-(--color-text-tertiary)" role="status">{empty}</p>
        )}
      >
        {found.length > 0 && (
          <MenuSection id="bots" aria-label={t('pageViewer:comments.botList')} className={MENU_SECTION}>
            <Header className={heading}>{t('pageViewer:comments.botList')}</Header>
            <Collection items={found.map((bot) => ({ ...bot, id: bot.thread_id }))} dependencies={[current]}>
              {(bot) => (
                <MenuItem id={bot.thread_id} textValue={bot.name} data-slot="menu-item" className={MENU_ROW}>
                  <BotAvatar name={bot.name} look={bot.avatar} size={20} />
                  <span className="truncate" title={bot.name}>{bot.name}</span>
                  {mark(bot.thread_id)}
                </MenuItem>
              )}
            </Collection>
          </MenuSection>
        )}
        {threads.length > 0 && (
          <MenuSection id="chats" aria-label={t('pageViewer:comments.otherChatList')} className={MENU_SECTION}>
            {bots.length > 0 && <Header className={heading}>{t('pageViewer:comments.otherChatList')}</Header>}
            <Collection items={threads.map((thread) => ({ ...thread, id: thread.thread_id }))} dependencies={[current]}>
              {(thread) => {
                const title = thread.title?.trim() || t('pageViewer:comments.untitledThread');
                const place = threadPlace(t, thread);
                const Icon = thread.home ? House : MessageSquare;
                return (
                  <MenuItem id={thread.thread_id} textValue={`${title}, ${place}`} data-slot="menu-item" className={MENU_ROW}>
                    <Icon aria-hidden className="h-4 w-4 flex-none text-(--color-text-tertiary)" />
                    <span className="flex min-w-0 flex-1 flex-col" title={title}>
                      <span className="truncate">{title}</span>
                      <span className="truncate text-[11px] text-(--color-text-tertiary)">{place}</span>
                    </span>
                    {mark(thread.thread_id)}
                  </MenuItem>
                );
              }}
            </Collection>
          </MenuSection>
        )}
      </Menu>
    </Autocomplete>
  );
}
