import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { formatList, monthDayClockTime } from '@/lib/format';
import type { ComputerRuntimeNote } from '@/types/computers';

/** Why this computer is still on its former Python environment. */
export function RuntimeUpdateNote({ note }: { note: ComputerRuntimeNote }) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <div className="computer-detail-copy" data-testid="computer-runtime-note">
      <p>
        {note.kind === 'packages' ? t('computers:computer.runtimeNote.packages', { packages: formatList(note.packages, locale) })
          : note.kind === 'space' ? t('computers:computer.runtimeNote.space')
          : t('computers:computer.runtimeNote.other')}
      </p>
      <p>{t('computers:computer.runtimeNote.next')}</p>
      <p className="mt-1 text-xs" style={{ color: 'var(--color-text-tertiary)', overflowWrap: 'anywhere' }}>
        {t('computers:computer.runtimeNote.tried', { time: monthDayClockTime(new Date(note.at), locale) })}{' '}
        {note.reason}
      </p>
    </div>
  );
}
