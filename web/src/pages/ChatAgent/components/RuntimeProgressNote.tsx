import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import { prepareStepLabel } from '../utils/computerStatus';
import { usePrepareStage, useRuntimeProgress } from '../hooks/computerPreparation';

export function RuntimeProgressNote({ computerId, hintId }: { computerId: string; hintId?: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const progress = useRuntimeProgress(computerId);
  const stage = usePrepareStage(computerId);
  const nextStep = stage && stage !== 'sandbox' ? prepareStepLabel(t, stage, 'ssh') : null;
  const size = (bytes: number) => formatBytes(bytes, locale);
  const label = progress?.phase === 'checking'
    ? t('computer.ssh.checkingFiles', 'Checking local files…')
    : progress?.phase === 'downloading' && progress.total > 0
      ? t('computer.ssh.downloadingFiles', 'Downloaded {{done}} of {{total}}', {
        done: size(progress.downloaded), total: size(progress.total),
      })
      : progress?.phase === 'installing'
        ? t('computer.ssh.installingFiles', 'Installing Python packages…')
        : nextStep ?? t('computer.ssh.preparingRuntime', 'Setting up Python…');
  return (
    <div id={hintId} className="computer-card-note text-xs tabular-nums" role="status">
      <div>{label}</div>
      {!!progress?.reused && <div>{t('computer.ssh.reusedPackages', 'Reused {{count}} packages', { count: progress.reused })}</div>}
      {progress?.phase === 'downloading' && progress.total > 0 && (
        <progress className="mt-1 block h-1 w-full" style={{ accentColor: 'var(--color-text-primary)' }} aria-label={label} max={progress.total} value={progress.downloaded} />
      )}
    </div>
  );
}
