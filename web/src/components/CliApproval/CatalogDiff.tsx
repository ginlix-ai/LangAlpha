import { useTranslation } from 'react-i18next';
import { FileDiff } from '@/components/FileDiff/FileDiff';
import type { CatalogFileChange } from '@/types/orgCatalog';

// Bare literals, so the locale parity test sees every label.
const KIND: Record<CatalogFileChange['change'], string> = {
  added: 'cliApproval.diff.added',
  removed: 'cliApproval.diff.removed',
  changed: 'cliApproval.diff.changed',
};

/**
 * What a catalog publish or make-live changes in the files, file by file,
 * each collapsible. The changed files open with their diff, or, when none
 * did (a new skill adds every file), the first one that has a diff, so the
 * dialog never opens on a closed list. How many files have no line-by-line
 * view is said above the list, so what was left out is seen unscrolled; the
 * list scrolls on its own, keeping the answer's buttons in view.
 */
export function CatalogDiff({ files }: { files: CatalogFileChange[] }) {
  const { t } = useTranslation();
  const notes = {
    empty: t('cliApproval.diff.empty'),
    unchanged: t('cliApproval.diff.unchanged'),
    binary: t('cliApproval.diff.binary'),
    tooLarge: t('cliApproval.diff.tooLarge'),
    cap: t('cliApproval.diff.cap'),
    other: t('cliApproval.diff.other'),
    executable: t('cliApproval.diff.executable'),
    notExecutable: t('cliApproval.diff.notExecutable'),
  };
  if (files.length === 0) {
    return <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>{t('cliApproval.diff.none')}</p>;
  }
  const opened = files.some((f) => f.change === 'changed' && f.diff)
    ? (f: CatalogFileChange) => f.change === 'changed' && !!f.diff
    : (f: CatalogFileChange) => f === files.find((g) => g.diff);
  const notShown = files.filter((f) => f.diff == null).length;
  return (
    <section className="grid gap-2" data-testid="cli-approval-diff">
      <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
        <h3 className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>
          {t('cliApproval.diff.title')}
        </h3>
        {notShown > 0 && (
          <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('cliApproval.diff.notShown', { count: notShown })}
          </p>
        )}
      </div>
      {/* Block, not grid or flex: a file clips its corners, and a clipping
          item in a grid row or flex column shrinks to fit the height cap. */}
      <div className="max-h-[min(26rem,45vh)] space-y-2 overflow-y-auto overscroll-contain">
        {files.map((file) => (
          <FileDiff
            key={file.path}
            file={file}
            label={t(KIND[file.change])}
            notes={notes}
            defaultOpen={opened(file)}
            wrap
          />
        ))}
      </div>
    </section>
  );
}
