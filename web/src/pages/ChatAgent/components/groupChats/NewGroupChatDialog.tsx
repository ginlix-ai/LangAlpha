/**
 * Making a group chat: its name, and any of the person's bots to bring in,
 * picked with `@` as the Bots panel picks them. It names the bots that will
 * be there unpicked, being in every chat of the workspace. Create makes the chat, puts
 * the picked bots in it, and opens it. A bot that could not be put in leaves
 * the chat made, and the person is told which.
 */
import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { X } from 'lucide-react';
import { apiErrorReason } from '@/api/errors';
import { MentionField } from '@/components/sharedWorkspaces/MentionField';
import { Dialog, DialogContent, DialogDescription, DialogTitle } from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { toast } from '@/components/ui/use-toast';
import { useMyBotPlaces, usePlaceBot, useSeatedBots } from '@/hooks/useBotSeats';
import { useIsMobile } from '@/hooks/useIsMobile';
import { formatList } from '@/lib/format';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import type { Bot } from '@/types/bots';
import { BotAvatar } from '../bots/BotAvatar';
import { useCreateGroupChat } from './useGroupChats';

const SHOWN = 4;
const MAX_TITLE = 255;
/** Bots in every chat the note names; more are counted. */
const NAMED = 4;

export default function NewGroupChatDialog({ open, workspaceId, workspaceName, onClose, onCreated }: {
  open: boolean;
  workspaceId: string;
  workspaceName: string;
  onClose: () => void;
  onCreated: (threadId: string) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const phone = useIsMobile();
  const nameId = useId();
  const botsId = useId();
  const [name, setName] = useState('');
  const [picked, setPicked] = useState<Bot[]>([]);
  const [query, setQuery] = useState('');
  const [listOpen, setListOpen] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const create = useCreateGroupChat(workspaceId);
  const place = usePlaceBot();
  const [busy, setBusy] = useState(false);

  // A bot in the whole workspace is in every group chat there already.
  const mine = useMyBotPlaces(workspaceId);
  const seated = useSeatedBots(workspaceId, { enabled: open }).data?.bots;
  const already = (seated ?? []).filter((b) => b.place === 'workspace')
    .sort((a, b) => Number(b.mine) - Number(a.mine) || a.name.localeCompare(b.name));
  const offered = mine.allowed ? mine.bots.filter((b) => b.place !== 'workspace').map((b) => b.bot) : [];
  const q = query.trim().replace(/^@/, '').toLowerCase();
  const found = offered.filter((b) => !picked.some((p) => p.bot_id === b.bot_id)
    && (!q || b.name.toLowerCase().includes(q) || b.handle.toLowerCase().includes(q)));

  const named = already.length > NAMED ? already.slice(0, NAMED - 1) : already;
  const alreadyNames = named.map((b) => (b.mine ? b.name : t('bots:groupChat.botOf', { name: b.name, owner: b.owner.name || t('sharedWorkspace.someone') })));
  if (named.length < already.length) alreadyNames.push(t('bots:groupChat.moreBots', { count: already.length - named.length }));

  const reset = () => {
    setName('');
    setPicked([]);
    setQuery('');
    setError(null);
  };
  const close = () => {
    if (busy) return;
    reset();
    onClose();
  };

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    const title = name.trim();
    if (!title || busy) return;
    setBusy(true);
    setError(null);
    let threadId: string;
    try {
      threadId = (await create.mutateAsync(title)).thread_id;
    } catch (err) {
      setError(apiErrorReason(err, t) ?? t('bots:groupChat.createFailed'));
      setBusy(false);
      return;
    }
    const results = await Promise.allSettled(
      picked.map((bot) => place.mutateAsync({ botId: bot.bot_id, workspaceId, place: 'chat', threadId })),
    );
    const missed = picked.filter((_, i) => results[i].status === 'rejected').map((b) => b.name);
    if (missed.length) {
      toast({
        variant: 'destructive',
        title: t('bots:groupChat.botsNotAdded', { count: missed.length, names: missed.join(', ') }),
        description: t('bots:groupChat.botsNotAddedHint'),
      });
    }
    setBusy(false);
    reset();
    onCreated(threadId);
  };

  const fieldStyle = {
    backgroundColor: 'var(--color-shell-fill, var(--color-border-muted))',
    border: '1px solid var(--color-shell-edge, var(--color-border-muted))',
    color: 'var(--color-text-primary)',
  };

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!next) close(); }}>
      <DialogContent
        className="sm:max-w-md"
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-page))',
          borderColor: 'var(--color-shell-edge, var(--color-border-muted))',
        }}
        data-testid="new-group-chat-dialog"
      >
        <div className="flex flex-col gap-1">
          <DialogTitle className="text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:groupChat.new')}
          </DialogTitle>
          <DialogDescription className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>
            {t('bots:groupChat.everyone', { workspace: workspaceName })}
          </DialogDescription>
        </div>
        <form onSubmit={(e) => void submit(e)} className="flex flex-col gap-4">
          <div className="flex flex-col gap-2">
            <label htmlFor={nameId} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
              {t('bots:groupChat.name')}
            </label>
            <Input
              id={nameId}
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder={t('bots:groupChat.namePlaceholder')}
              maxLength={MAX_TITLE}
              disabled={busy}
              className={cn('w-full', phone && 'min-h-11')}
              style={fieldStyle}
              autoFocus={!phone}
              data-testid="group-chat-name"
            />
          </div>
          {mine.allowed && offered.length > 0 && (
            <div className="flex flex-col gap-2">
              <label htmlFor={botsId} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
                {t('bots:groupChat.yourBots')}{' '}
                <span className="font-normal" style={{ color: 'var(--color-text-tertiary)' }}>{t('bots:groupChat.optional')}</span>
              </label>
              <div className={cn('flex min-w-0', phone && '[&_[data-slot=input]]:min-h-11')}>
                <MentionField
                  id={botsId}
                  label={t('bots:groupChat.addBotLabel')}
                  placeholder={picked.length ? '' : t('bots:groupChat.addBot')}
                  busy={busy}
                  open={listOpen}
                  setOpen={setListOpen}
                  value={query}
                  onChange={setQuery}
                  optionClassName={phone ? 'min-h-11' : undefined}
                  empty={q && !found.length ? t('workspaces:sharedWorkspace.bots.noMatch') : !found.length ? t('bots:groupChat.allPicked') : undefined}
                  onPick={(id) => {
                    const bot = offered.find((b) => b.bot_id === id);
                    setQuery('');
                    if (bot) setPicked((list) => [...list, bot]);
                  }}
                  options={found.slice(0, q ? 8 : SHOWN).map((bot) => ({
                    id: bot.bot_id,
                    content: (
                      <>
                        <BotAvatar name={bot.name} size={22} look={bot.settings?.avatar} />
                        <span className="flex min-w-0 items-baseline gap-1.5">
                          <span className="max-w-[12rem] shrink-0 truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>{bot.name}</span>
                          <span className="min-w-0 truncate font-mono text-xs" style={{ color: 'var(--color-text-tertiary)' }}>@{bot.handle}</span>
                        </span>
                      </>
                    ),
                  }))}
                >
                  {picked.map((bot) => (
                    <span
                      key={bot.bot_id}
                      className="inline-flex h-7 max-w-[12rem] shrink-0 items-center gap-1 rounded-md ps-2 pe-1 font-mono text-sm"
                      style={{ backgroundColor: 'var(--color-accent-soft)', color: 'var(--color-accent-primary)' }}
                      data-testid="group-chat-bot-chip"
                    >
                      <span className="truncate">@{bot.handle}</span>
                      <button
                        type="button"
                        onClick={() => setPicked((list) => list.filter((b) => b.bot_id !== bot.bot_id))}
                        className="tap-target rounded-sm p-0.5 hover:bg-foreground/10"
                        aria-label={t('bots:groupChat.removeBot', { name: bot.name })}
                        disabled={busy}
                      >
                        <X className="h-3 w-3" />
                      </button>
                    </span>
                  ))}
                  {!picked.length && <span aria-hidden className="ps-1.5 font-mono text-sm" style={{ color: 'var(--color-text-tertiary)' }}>@</span>}
                </MentionField>
              </div>
            </div>
          )}
          {already.length > 0 && (
            <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }} data-testid="group-chat-bots-already">
              {t('bots:groupChat.alreadyHere', { count: already.length, names: formatList(alreadyNames, locale) })}
            </p>
          )}
          {error && <p role="alert" className="text-sm" style={{ color: 'var(--color-loss)' }}>{error}</p>}
          <div className="flex justify-end gap-3">
            <button
              type="button"
              onClick={close}
              disabled={busy}
              className="tap-target rounded-md border px-4 py-2 text-sm font-medium transition-colors hover:bg-foreground/5 disabled:opacity-50"
              style={{ borderColor: 'var(--color-border-default)', color: 'var(--color-text-primary)' }}
            >
              {t('common.cancel')}
            </button>
            <button
              type="submit"
              disabled={busy || !name.trim()}
              className="tap-target rounded-md px-4 py-2 text-sm font-medium transition-colors disabled:cursor-not-allowed disabled:opacity-50"
              style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
              data-testid="create-group-chat"
            >
              {busy ? t('bots:groupChat.creating') : t('bots:groupChat.create')}
            </button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}
