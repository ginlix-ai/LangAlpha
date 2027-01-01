/**
 * A file an order or a plan kept, open: its header, and the copy itself. The
 * original is a link away while there is one.
 */
import type { Ref } from 'react';
import { ArrowLeft, Download } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { useLocale } from '@/hooks/useLocale';
import { withCopy } from '@/i18n';
import { importAgain } from '@/lib/importAgain';
import { lazyView } from '@/lib/lazyWithMotion';
import { DriveLoading } from '@/pages/Drive/components/DriveLoading';
import '@/pages/Drive/Drive.css';
import { useLinkActions } from '@/pages/ChatAgent/contexts/LinkActionsContext';
import { keptAt, originalHref, sinceThen, useDriveNow, useKeptDownload, type KeptFile } from './keptFiles';

/** "Memo · v3 · Now v5 · Saved Dec 31, 1:27 PM", as much of it as there is. */
function keptLine(kept: KeptFile, since: string | null, t: ReturnType<typeof useTranslation>['t'], locale: string): string {
  const { file } = kept;
  const version = file.memo && file.seq ? t('orders:rationale.version', { version: file.seq }) : null;
  return [version, since, keptAt(file, t, locale)].filter(Boolean).join(' · ');
}

const ACTION = 'press tap-target inline-flex h-8 shrink-0 items-center gap-1.5 rounded-md px-2.5 text-xs font-medium text-(--color-text-secondary) hover:bg-(--color-bg-hover) hover:text-(--color-text-primary) disabled:opacity-60';

/** Open in Drive or the workspace, and Download. `here` is the workspace the panel is in, whose files open beside the chat. */
function KeptFileActions({ kept, href, here }: { kept: KeptFile; href: string | null; here?: string }) {
  const { t } = useTranslation();
  const { openAppRoute } = useLinkActions();
  const { save, saving } = useKeptDownload(kept);
  const { file } = kept;
  // The chat opens a file its own address names, so the reader stays in the chat.
  const inPlace = file.source === 'workspace' && !!here && file.workspace_id === here;
  return (
    <div className="flex shrink-0 items-center gap-0.5">
      {href && (
        <Link
          to={inPlace ? { search: `?${new URLSearchParams({ file: file.path })}` } : href}
          onClick={(e) => { if (file.source === 'drive' && openAppRoute?.(href)) e.preventDefault(); }}
          className={ACTION}
        >
          {t(file.source === 'drive' ? 'orders:rationale.openDrive' : 'orders:rationale.openWorkspace')}
        </Link>
      )}
      <button
        type="button"
        onClick={() => void save()}
        disabled={saving}
        aria-busy={saving || undefined}
        aria-label={t('orders:rationale.download')}
        title={t('orders:rationale.download')}
        className={ACTION}
      >
        <Download className="h-4 w-4" aria-hidden />
      </button>
    </div>
  );
}

function useOriginal(kept: KeptFile) {
  const now = useDriveNow(kept.by, [kept.file])(kept.file);
  return { now, href: originalHref(kept.file, now) };
}

/** The header a dialog shows over the file; `onBack` where it was opened from something the dialog still holds. */
export function KeptFileHeader({ kept, labelId, onBack, backRef }: {
  kept: KeptFile;
  labelId: string;
  onBack?: () => void;
  backRef?: Ref<HTMLButtonElement>;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { now, href } = useOriginal(kept);
  return (
    // Clear of the dialog's own close button, which sits in the corner.
    <div className="flex items-center gap-2 pr-6">
      {onBack && (
        <button
          ref={backRef}
          type="button"
          onClick={onBack}
          aria-label={t('orders:rationale.back')}
          title={t('orders:rationale.back')}
          className="press tap-target -ml-2 grid h-8 w-8 shrink-0 place-items-center rounded-md text-(--color-text-secondary) hover:bg-(--color-bg-hover) hover:text-(--color-text-primary)"
        >
          <ArrowLeft className="h-4 w-4" aria-hidden />
        </button>
      )}
      <div className="min-w-0 flex-1">
        <h2 id={labelId} className="truncate text-sm font-semibold text-(--color-text-primary)" title={kept.file.name}>{kept.file.name}</h2>
        <p className="truncate text-xs tabular-nums text-(--color-text-tertiary)">{keptLine(kept, sinceThen(kept.file, now, t), t, locale)}</p>
      </div>
      <KeptFileActions kept={kept} href={href} />
    </div>
  );
}

/** The same said in one line, for a panel whose tab already names the file. */
export function KeptFileBar({ kept, workspaceId }: { kept: KeptFile; workspaceId: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { now, href } = useOriginal(kept);
  return (
    <div className="flex min-h-[38px] shrink-0 items-center justify-between gap-2 border-b border-(--color-border-muted) py-1 pl-4 pr-2" data-testid="kept-file-bar">
      <p className="min-w-0 truncate text-xs tabular-nums text-(--color-text-tertiary)">{keptLine(kept, sinceThen(kept.file, now, t), t, locale)}</p>
      <KeptFileActions kept={kept} href={href} here={workspaceId} />
    </div>
  );
}

/** The copy itself, filling the box it is given. The viewers and their copy load when a file is first opened. */
export const KeptFileView = lazyView(
  withCopy(importAgain(() => import('./KeptFileBody')), ['chatView', 'filePanel', 'pageViewer', 'toolArtifact']),
  DriveLoading,
);
