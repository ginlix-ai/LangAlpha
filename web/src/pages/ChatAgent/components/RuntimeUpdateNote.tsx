import { CircleAlert } from 'lucide-react';
import { useTranslation } from 'react-i18next';

import { NoticePanel } from '@/components/ui/notice-panel';
import { useLocale } from '@/hooks/useLocale';
import { formatList, monthDayClockTime } from '@/lib/format';
import type { ComputerRuntimeNote } from '@/types/computers';

import { asTitle } from './connectionNote';

/** Why this computer is still on its former Python environment. */
export function RuntimeUpdateNote({ note }: { note: ComputerRuntimeNote }) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <div data-testid="computer-runtime-note">
      <NoticePanel icon={CircleAlert} tone="warning" className="computer-notice"
        title={asTitle(note.kind === 'packages' ? t('computers:computer.runtimeNote.packages', { packages: formatList(note.packages, locale) })
          : note.kind === 'space' ? t('computers:computer.runtimeNote.space')
          : t('computers:computer.runtimeNote.other'))}>
        {note.reason && <p style={{ overflowWrap: 'anywhere' }}>{note.reason}</p>}
        <p>{t('computers:computer.runtimeNote.next')}</p>
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('computers:computer.runtimeNote.tried', { time: monthDayClockTime(new Date(note.at), locale) })}
        </p>
      </NoticePanel>
    </div>
  );
}
