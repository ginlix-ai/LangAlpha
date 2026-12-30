import { useLocation } from 'react-router';
import { skipToken, useQuery } from '@tanstack/react-query';
import { MessageCircleDashed } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Popover, PopoverClose, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { toast } from '@/components/ui/use-toast';
import { queryKeys } from '@/lib/queryKeys';
import { getSideChats } from '../../utils/api';
import { useArrival } from '../../hooks/useArrival';
import { readSideFind } from '../../utils/findRoute';
import { sentMessageWords } from '../messageList/sentMessage';
import { SideChatSession, type SideDraft } from './sideChat';
import type { ChatTabSpec } from './types';

interface Props {
  workspaceId: string;
  parentId: string;
  openChat: (chat: ChatTabSpec) => void;
}

export function SideChats({ workspaceId, parentId, openChat }: Props) {
  const { t } = useTranslation();
  const { data: chats, isError } = useQuery({
    queryKey: queryKeys.threads.sideChats(parentId),
    queryFn: ({ signal }) => getSideChats(parentId, signal),
    gcTime: 0, staleTime: 0, retry: 1,
  });
  const { data: drafts = [] } = useQuery<SideDraft[]>({
    queryKey: queryKeys.threads.sideDrafts(parentId), queryFn: skipToken,
    gcTime: 60 * 60_000,
  });
  const pendingIds = new Set(drafts.map((tab) => tab.sideChat.threadId));
  const rows = [
    ...drafts.map(({ chatId, title, sideChat }) => ({ chatId, title, sideChat, threadId: sideChat.threadId })),
    ...(chats ?? []).filter((row) => !pendingIds.has(row.thread_id)).map(({ thread_id: threadId, title }) => ({
      chatId: `side:${threadId}`, title: sentMessageWords(title ?? '') || t('chatView:chat.sideChat.title'),
      threadId, sideChat: undefined,
    })),
  ];
  const open = (tab: (typeof rows)[number]) => openChat({
    chatId: tab.threadId ? `side:${tab.threadId}` : tab.chatId,
    title: tab.title,
    sideChat: tab.sideChat ?? new SideChatSession({ workspaceId, threadId: tab.threadId }),
  });

  // An address naming one of them (a search's hit) opens it; the find in it
  // is the pane's own to take (SideChatPane).
  const { search } = useLocation();
  useArrival(!!chats || isError, () => {
    const asked = readSideFind(search)?.threadId;
    if (!asked) return;
    const tab = rows.find((row) => row.threadId === asked);
    if (tab) open(tab);
    else toast({ title: t(`chatView:find.${isError ? 'failed' : 'missing'}`) });
  });

  if (!rows.length) return null;

  const label = t('chatView:chat.sideChat.list');
  return (
    <Popover>
      <PopoverTrigger asChild>
        <button type="button" aria-label={label} title={label}
          className="tap-target [--tap-target-w:40px] rounded-md p-2 text-(--color-text-secondary) hover:bg-(--color-border-muted)">
          <MessageCircleDashed size={18} />
        </button>
      </PopoverTrigger>
      <PopoverContent align="end" className="w-72 p-2 text-sm" aria-label={label}>
        <h2 className="px-2 py-1.5 text-xs font-medium text-(--color-text-tertiary)">{label}</h2>
        <div className="max-h-72 overflow-y-auto">
          {rows.map((tab) => (
            <PopoverClose key={tab.chatId} asChild>
              <button type="button" title={tab.title}
                className="tap-target block w-full pointer-coarse:min-h-11 truncate rounded-md p-2 text-left hover:bg-(--color-border-muted)"
                onClick={() => open(tab)}>
                {tab.title}
              </button>
            </PopoverClose>
          ))}
        </div>
      </PopoverContent>
    </Popover>
  );
}
