/**
 * Moving a workspace bot to another shared workspace the viewer may make
 * bots in. Its own memory goes with it. Its conversations stay behind as
 * ordinary threads of the old workspace, whose memory it no longer works
 * with, so the dialog says so before the move.
 */
import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Select } from '@/components/ui/select';
import { apiErrorDetailMessage, apiErrorObject } from '@/api/errors';
import { useBotWorkspaceChoices, useMoveWorkspaceBot } from '@/hooks/useWorkspaceBots';
import type { WorkspaceBot } from '@/types/workspaceBots';
import { RowError } from './rowParts';

export function MoveBotDialog({ bot, open, onOpenChange }: {
  bot: WorkspaceBot;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const { t } = useTranslation();
  const id = useId();
  const move = useMoveWorkspaceBot(bot.bot_id);
  const from = bot.workspace;
  const choices = useBotWorkspaceChoices().filter((choice) => choice.workspace_id !== from.workspace_id);
  const [picked, setPicked] = useState<string>('');
  const [error, setError] = useState<string | null>(null);
  const target = choices.find((choice) => choice.workspace_id === picked) ?? null;
  const busy = move.isPending;

  const submit = async () => {
    if (!target || busy) return;
    setError(null);
    try {
      await move.mutateAsync(target.workspace_id);
      onOpenChange(false);
    } catch (err) {
      const type = apiErrorObject(err)?.type;
      setError(type === 'bot_busy' || type === 'bot_makers_managers'
        ? apiErrorDetailMessage(err, t) || t('bots:move.failed')
        : t('bots:move.failed'));
    }
  };

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!busy) onOpenChange(next); }}>
      <DialogContent closeDisabled={busy}>
        <DialogHeader>
          <DialogTitle>{t('bots:move.title', { name: bot.name })}</DialogTitle>
          <DialogDescription className="wrap-anywhere">
            {t('bots:move.notice', { name: bot.name, workspace: from.name })}
          </DialogDescription>
        </DialogHeader>
        {choices.length ? (
          <label htmlFor={id} className="flex min-w-0 flex-col gap-1.5 text-sm font-medium">
            {t('bots:move.to')}
            <Select
              id={id}
              data-testid="move-bot-target"
              value={picked}
              disabled={busy}
              onChange={(e) => { setPicked(e.target.value); setError(null); }}
            >
              <option disabled value="">{t('bots:move.choose')}</option>
              {choices.map((choice) => (
                <option key={choice.workspace_id} value={choice.workspace_id}>{choice.name}</option>
              ))}
            </Select>
          </label>
        ) : (
          <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>{t('bots:move.nowhere')}</p>
        )}
        {error && <RowError message={error} />}
        <DialogFooter>
          <Button variant="ghost" onClick={() => onOpenChange(false)} disabled={busy}>{t('common.cancel')}</Button>
          <Button onClick={() => void submit()} disabled={!target || busy} aria-busy={busy}>
            {t('bots:move.submit')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
