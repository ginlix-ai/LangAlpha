import { ChevronRight } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import { cn } from '@/lib/utils';
import { fileGlyph } from '@/pages/ChatAgent/components/filePanel/fileMeta';
import type { OrderFile } from '@/types/orders';
import { fileKey, keptFileId, keptVersion, sinceThen, useDriveNow, type KeptBy, type KeptFile } from './keptFiles';

/** On a card, one chip a file: a memo with its version, any other with its size. Text alone where nothing opens it. */
export function KeptFileChips({ by, files, onOpen }: {
  by: KeptBy | null;
  files: readonly OrderFile[];
  onOpen?: (kept: KeptFile) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  if (!files.length) return null;
  return (
    <ul className="flex flex-wrap gap-1.5" data-testid="kept-files">
      {files.map((file) => {
        const Glyph = fileGlyph(file.name);
        const inside = (
          <>
            <Glyph className="h-3.5 w-3.5 shrink-0 text-(--color-text-tertiary)" aria-hidden />
            {/* The spaces are for the button's spoken name; the row lays them out by its gap. */}
            <span className="min-w-0 truncate">{file.name}</span>{' '}
            <span className="shrink-0 tabular-nums text-(--color-text-tertiary)">
              {file.memo && file.seq ? t('orders:rationale.version', { version: file.seq }) : formatBytes(file.size, locale)}
            </span>
          </>
        );
        const chip = 'flex min-w-0 max-w-full items-center gap-1.5 rounded-md border border-(--color-border-muted) px-2.5 py-1 text-xs text-(--color-text-primary)';
        return (
          <li key={fileKey(file)} className="min-w-0 max-w-full">
            {by && onOpen ? (
              <button
                type="button"
                className={cn(chip, 'press tap-target hover:bg-(--color-bg-hover)')}
                onClick={(e) => { e.stopPropagation(); onOpen({ by, file }); }}
              >
                {inside}
              </button>
            ) : (
              <span className={chip}>{inside}</span>
            )}
          </li>
        );
      })}
    </ul>
  );
}

/** In an order's record, one row a file, with what became of the original since. */
export function KeptFileRows({ by, files, onOpen }: {
  by: KeptBy;
  files: readonly OrderFile[];
  onOpen: (kept: KeptFile) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useDriveNow(by, files);
  return (
    <ul className="flex flex-col gap-2">
      {files.map((file) => {
        const Glyph = fileGlyph(file.name);
        const since = sinceThen(file, now(file), t);
        return (
          <li key={fileKey(file)}>
            <button
              type="button"
              data-kept={keptFileId({ by, file })}
              onClick={() => onOpen({ by, file })}
              className="press flex w-full items-center gap-2.5 rounded-lg border border-(--color-border-muted) px-3 py-2 text-left hover:bg-(--color-bg-hover)"
            >
              <Glyph className="h-4 w-4 shrink-0 text-(--color-text-tertiary)" aria-hidden />
              <span className="min-w-0 flex-1">
                <span className="block truncate text-[0.8125rem] font-medium text-(--color-text-primary)">{file.name}</span>{' '}
                <span className="block truncate text-xs tabular-nums text-(--color-text-tertiary)">{keptVersion(file, t, locale)}</span>
              </span>{' '}
              {since && <span className="shrink-0 text-xs tabular-nums text-(--color-text-tertiary)">{since}</span>}
              <ChevronRight className="h-3.5 w-3.5 shrink-0 text-(--color-text-tertiary)" aria-hidden />
            </button>
          </li>
        );
      })}
    </ul>
  );
}
