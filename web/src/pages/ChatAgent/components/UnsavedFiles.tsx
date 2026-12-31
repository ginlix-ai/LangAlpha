import { useTranslation } from 'react-i18next';

import { useLocale } from '@/hooks/useLocale';
import type { UnsavedFile } from '@/types/api';

import { unsavedReasonLabel } from './filePanel/unsavedReason';
import { ShortList } from './ShortList';

/** The files no backup holds, each with why. */
export function UnsavedFiles({ files, total, shows }: {
  /** With its workspace, where they are from several. */
  files: (UnsavedFile & { workspace?: string })[];
  total?: number;
  shows?: number;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <ShortList label={t('computers:computer.move.unsaved')} total={total} shows={shows}
      rows={files.map((f) => {
        const path = f.workspace ? `${f.workspace}/${f.path}` : f.path;
        return (
          <div key={path} className="flex items-baseline gap-3" title={`${path}\n${unsavedReasonLabel(t, f, locale)}`}>
            <FileName path={path} />
            <span className="shrink-0" style={{ color: 'var(--color-text-secondary)' }}>
              {t(`computers:computer.move.why.${f.reason}`, { defaultValue: t('computers:computer.move.why.failed') })}
            </span>
          </div>
        );
      })} />
  );
}

/** Its folders give way first and its end never does, which is what tells two exports apart. */
function FileName({ path }: { path: string }) {
  const cut = path.lastIndexOf('/') + 1;
  const file = path.slice(cut);
  return (
    <span className="flex min-w-0 flex-1 font-mono" style={{ color: 'var(--color-text-primary)' }}>
      {/* Never narrower than a letter and its ellipsis, which would show as a sliver. */}
      {cut > 0 && <span className="min-w-[3ch] shrink-[9999] truncate" style={{ color: 'var(--color-text-tertiary)' }}>{path.slice(0, cut)}</span>}
      <span className="min-w-0 truncate">{file.slice(0, -14)}</span>
      <span className="shrink-0">{file.slice(-14)}</span>
    </span>
  );
}
