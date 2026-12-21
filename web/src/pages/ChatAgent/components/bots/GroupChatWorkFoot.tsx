import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import type { BotGroupChat } from '@/types/api';
import { useRouteLeaveGuard } from '../../contexts/RouteLeaveGuardContext';
import { threadPath } from '../../utils/chatRoutes';
import { FOOT_ACTION, ReadOnlyFoot } from './ReadOnlyFoot';

/** In the composer's place under a workspace bot's work for one group chat:
 *  its calls are made and answered in that chat, so the way on is there. */
export function GroupChatWorkFoot({ chat }: { chat: BotGroupChat }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const guardLeave = useRouteLeaveGuard();
  const title = chat.title || t('bots:groupChat.untitled');
  return (
    <ReadOnlyFoot text={t('bots:calls.workNote')}>
      <button
        type="button"
        className={FOOT_ACTION}
        data-testid="open-group-chat"
        onClick={() => guardLeave(() => navigate(threadPath(chat.thread_id), {
          state: { workspaceId: chat.workspace_id, groupChat: true },
        }))}
      >
        {t('bots:calls.openChat', { chat: title })}
      </button>
    </ReadOnlyFoot>
  );
}
