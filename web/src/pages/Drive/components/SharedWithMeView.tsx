import type React from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { Copy, FileText, MoreHorizontal } from 'lucide-react';
import type { SharedWithMe } from '@/api/sharedWithMe';
import { ListError } from '@/components/mcp/McpPrimitives';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useSharedWithMe } from '@/hooks/useSharedWithMe';
import { mediumDate, relativeTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
import { useDriveContext } from '../driveContext';
import { loadFailedLine } from '../driveRefusal';
import { DriveViews } from './DriveViews';
import { EntryGlyph } from './EntryGlyph';
import type { MenuParts } from './EntryMenuItems';
import { EntryName } from './EntryName';
import { PaneFrame } from './PaneFrame';
import { RowOpener } from './RowOpener';
import { RowsSkeleton } from './RowsSkeleton';
import { SharedLinkItems } from './SharedLinkItems';
import { SpaceTitle } from './SpaceSwitcher';

/** Who a link came from: whoever shared it with members, or nobody by name for one open to anyone. */
function fromWhom(t: TFunction, file: SharedWithMe): string {
  if (file.audience === 'public') return t('drive:shared.publicLink');
  return file.shared_by ?? t('drive:who.someone');
}

/** Who else opens it. */
function withWhom(t: TFunction, file: SharedWithMe): string {
  if (file.audience === 'public') return t('drive:shared.anyone');
  return file.audience_name ?? t('drive:spaces.organization');
}

/** What can be done to a file shared with the person, the same in a row's menu and its context menu. */
function SharedMenuItems({ file, open, parts }: { file: SharedWithMe; open: boolean; parts: MenuParts }) {
  const { t } = useTranslation();
  const { go, ask } = useDriveContext();
  const { Item } = parts;
  return (
    <>
      <Item onSelect={() => go({ shared: true, link: file.code })}>
        <FileText className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:place.open')}
      </Item>
      <Item onSelect={() => ask.saveShared(file)}>
        <Copy className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:shared.saveCopyAsk')}
      </Item>
      <SharedLinkItems file={file} open={open} parts={parts} />
    </>
  );
}

function SharedRow({ file, compact, active }: { file: SharedWithMe; compact: boolean; active: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { go } = useDriveContext();
  const when = relativeTime(file.updated_at, locale, now);
  const by = fromWhom(t, file);
  const to = withWhom(t, file);
  return (
    <ContextMenu>
      <ContextMenuTrigger asChild>
        <div
          role="listitem"
          className={cn('drive-row drive-shared-row', compact && 'is-compact', active && 'is-active')}
          data-testid={`shared-row-${file.code}`}
        >
          <RowOpener
            className="drive-row-main"
            onOpen={() => go({ shared: true, link: file.code })}
            active={active}
            button={{ 'data-drive-row': true }}
          >
            <EntryGlyph name={file.name} className="drive-row-icon" />
            <span className="drive-row-text">
              <span className="drive-row-title">
                <EntryName name={file.name} className="drive-row-name" />
                {!file.opened_at && !active && (
                  <span className="drive-shared-new" title={t('drive:shared.new')}>
                    <span className="sr-only">{t('drive:shared.new')}</span>
                  </span>
                )}
              </span>
              {compact && (
                <span className="drive-row-sub">
                  <span className="drive-row-facts">{[by, when].join(' · ')}</span>
                </span>
              )}
            </span>
            {!compact && (
              <>
                <span className="drive-col drive-shared-by" title={by}>{by}</span>
                <span className="drive-col drive-shared-with" title={to}>{to}</span>
                <span className="drive-col" title={mediumDate(new Date(file.updated_at), locale)}>{when}</span>
              </>
            )}
          </RowOpener>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button type="button" className="drive-row-kebab tap-target" aria-label={t('drive:actions.more', { name: file.name })}>
                <MoreHorizontal className="h-4 w-4" aria-hidden="true" />
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <SharedMenuItems file={file} open={active} parts={{ Item: DropdownMenuItem, Separator: DropdownMenuSeparator }} />
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </ContextMenuTrigger>
      <ContextMenuContent>
        <SharedMenuItems file={file} open={active} parts={{ Item: ContextMenuItem, Separator: ContextMenuSeparator }} />
      </ContextMenuContent>
    </ContextMenu>
  );
}

/**
 * The files other people shared with the person by link: with a team of
 * theirs, there on their own, and with the organization or anyone, once
 * opened. What they reach in a Drive or a workspace is not here, since it is
 * already there. One they have not opened carries a dot.
 */
export function SharedWithMeView({ openCode, compact, foot }: {
  openCode: string | null;
  compact: boolean;
  /** Pinned under the rows, as under the files (`DriveList`). */
  foot?: React.ReactNode;
}) {
  const { t } = useTranslation();
  const list = useSharedWithMe();
  const files = list.data?.files ?? [];
  let body: React.ReactNode;
  if (list.error && !list.data) {
    body = <ListError onRetry={() => void list.refetch()}>{loadFailedLine(list.error, t)}</ListError>;
  } else if (!list.data) {
    body = <RowsSkeleton rows={5} compact={compact} />;
  } else if (files.length === 0) {
    body = <EmptyState message={t('drive:shared.none')} />;
  } else {
    body = (
      <>
        {!compact && (
          <div className="drive-columns drive-shared-columns" aria-hidden="true">
            <span className="drive-col drive-col-name">{t('common.name')}</span>
            <span className="drive-col">{t('drive:shared.columns.by')}</span>
            <span className="drive-col">{t('drive:shared.columns.with')}</span>
            <span className="drive-col">{t('drive:shared.columns.changed')}</span>
          </div>
        )}
        <div role="list" data-drive-rows aria-label={t('drive:shared.title')}>
          {files.map((file) => (
            <SharedRow key={file.code} file={file} compact={compact} active={file.code === openCode} />
          ))}
        </div>
        {list.data.truncated && <p className="drive-shared-more">{t('drive:shared.truncated', { count: files.length })}</p>}
      </>
    );
  }
  return (
    <PaneFrame
      className={cn('drive-shared', compact && 'is-compact')}
      title={<SpaceTitle />}
      views={<DriveViews current="shared" compact={compact} />}
      compact={compact}
      foot={foot}
    >
      <div className="drive-pane-pad">{body}</div>
    </PaneFrame>
  );
}
