import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { ModalShell } from '@/components/ui/ModalShell';
import type { ConfiguredProvider } from '@/hooks/useConfiguredProviders';
import { useRemoveAccess } from '@/hooks/useModelAccessActions';
import { apiErrorDetail } from '@/api/errors';

/**
 * Confirms disconnecting a subscription or removing a key, runs it, and keeps
 * the dialog open with the reason when it fails. Mounted only while open.
 */
export function RemoveAccessDialog({
  provider,
  name,
  onClose,
  onRemoved,
  stacked = false,
}: {
  provider: ConfiguredProvider;
  /** How the row names the provider. */
  name: string;
  onClose: () => void;
  onRemoved?: () => void;
  /** Opened over another shell (the manage sheet). */
  stacked?: boolean;
}) {
  const { t } = useTranslation();
  const titleId = useId();
  const remove = useRemoveAccess();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const subscription = provider.access_type === 'oauth';
  const computer = provider.provider === 'codex-oauth' && !!provider.computer_id;

  const confirm = async () => {
    setBusy(true);
    setError(null);
    try {
      await remove(provider);
    } catch (err) {
      const detail = apiErrorDetail(err);
      setError(typeof detail === 'string' && detail ? detail : t(subscription ? 'models:modelAccess.remove.disconnectFailed' : 'models:modelAccess.remove.removeFailed'));
      setBusy(false);
      return;
    }
    setBusy(false);
    onRemoved?.();
    onClose();
  };

  return (
    <ModalShell
      labelId={titleId}
      title={t(computer ? 'models:chatgptComputer.switchTitle' : subscription ? 'models:modelAccess.remove.disconnectTitle' : 'models:modelAccess.remove.removeTitle', { name })}
      onClose={onClose}
      closeDisabled={busy}
      width="narrow"
      stacked={stacked}
      message={!busy && error}
      footer={
        <div className="flex items-center justify-end gap-2">
          <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>
            {t('common.cancel')}
          </Button>
          <Button type="button" variant={computer ? undefined : 'destructive'} onClick={confirm} disabled={busy} aria-busy={busy}>
            {busy
              ? t(computer ? 'models:chatgptComputer.working' : subscription ? 'models:modelAccess.remove.disconnecting' : 'models:modelAccess.remove.removing')
              : t(computer ? 'models:chatgptComputer.useServer' : subscription ? 'models:modelAccess.remove.disconnect' : 'models:modelAccess.remove.remove')}
          </Button>
        </div>
      }
    >
      <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>
        {t(computer ? 'models:chatgptComputer.switchNote' : subscription ? 'models:modelAccess.remove.disconnectBody' : 'models:modelAccess.remove.removeBody')}
      </p>
    </ModalShell>
  );
}
