import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Plus, X } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useBotsInSharedAccess, usePlaceBot } from '@/hooks/useBotSeats';
import { seatableWorkspaces } from '@/lib/botSeats';
import { useSharedWorkspaces } from '@/hooks/useSharedWorkspaces';
import { SettingRow } from '@/pages/Settings/components/SettingsLayout';
import type { Bot } from '@/types/bots';

/**
 * The shared workspaces a bot is in, where its owner can call it in a
 * thread: each says when it is in single chats there rather than the whole
 * workspace, and takes it out of the workspace and all its chats. The picker
 * puts it in a whole workspace, among those that let members bring bots and
 * do not hold it yet. Absent unless the person may use bots there (`act`).
 */
export function BotSeatsRow({ bot }: { bot: Bot }) {
  const { act } = useBotsInSharedAccess();
  if (!act) return null;
  return <SeatsRow bot={bot} />;
}

function SeatsRow({ bot }: { bot: Bot }) {
  const { t } = useTranslation();
  const shared = useSharedWorkspaces();
  const seat = usePlaceBot();
  const [failed, setFailed] = useState(false);
  const seats = bot.seats ?? [];
  const entries = shared.data?.workspaces ?? [];
  const addable = seatableWorkspaces(entries, bot);

  const change = (workspaceId: string, place: 'workspace' | 'out') => {
    setFailed(false);
    seat.mutateAsync({ botId: bot.bot_id, workspaceId, place }).catch(() => setFailed(true));
  };

  return (
    <SettingRow label={t('bots:settings.seats.label')} description={t('bots:settings.seats.desc')} wide>
      <div className="flex min-w-0 flex-col items-stretch gap-2" data-testid="bot-seats">
        {seats.length > 0 && (
          <ul className="flex min-w-0 flex-col gap-1">
            {seats.map((s) => (
              <li key={s.workspace_id} className="flex min-w-0 items-center gap-2 rounded-md border px-2.5 py-1.5 text-sm" style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}>
                <span className="min-w-0 flex-1 truncate">{s.workspace_name}</span>
                {s.place === 'chats' && (
                  <span className="shrink-0 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                    {t('bots:settings.seats.inChats', { count: s.chats.length })}
                  </span>
                )}
                <button
                  type="button"
                  className="tap-target flex h-6 w-6 shrink-0 items-center justify-center rounded-md hover:bg-(--color-bg-hover) focus-visible:ring-2 focus-visible:ring-ring"
                  style={{ color: 'var(--color-text-tertiary)' }}
                  aria-label={t('bots:settings.seats.remove', { workspace: s.workspace_name })}
                  title={t('bots:settings.seats.remove', { workspace: s.workspace_name })}
                  disabled={seat.isPending}
                  onClick={() => change(s.workspace_id, 'out')}
                >
                  <X aria-hidden className="h-3.5 w-3.5" />
                </button>
              </li>
            ))}
          </ul>
        )}
        <DropdownMenu modal={false}>
          <DropdownMenuTrigger asChild>
            <Button type="button" variant="outline" size="sm" className="gap-1.5 self-start" disabled={seat.isPending || addable.length === 0}>
              <Plus aria-hidden className="h-3.5 w-3.5" />
              {entries.length === 0
                ? t('bots:settings.seats.noneToAdd')
                : entries.some((e) => e.shared.member_bots)
                  ? t('bots:settings.seats.add')
                  : t('bots:settings.seats.noneAllow')}
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="start" sideOffset={4} className="max-w-[min(20rem,calc(100vw-2rem))]">
            {addable.map((e) => (
              <DropdownMenuItem key={e.workspace.workspace_id} onSelect={() => change(e.workspace.workspace_id, 'workspace')}>
                <span className="min-w-0 truncate">{e.workspace.name}</span>
              </DropdownMenuItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
        {failed && <p role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{t('bots:settings.seats.failed')}</p>}
      </div>
    </SettingRow>
  );
}
