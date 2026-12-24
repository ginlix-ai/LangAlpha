import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { RotateCcw, Trash2 } from 'lucide-react';
import { ConfirmStrip, HeaderButton, ListError } from '@/components/mcp/McpPrimitives';
import { useDriveSpaces, useDriveTrash } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { formatBytes, formatTimestamp, relativeTime } from '@/lib/format';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
import { isKnowledgeBase, type DriveTrashItem } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { parentOf } from '../drivePaths';
import { allowanceContext } from '../driveUsage';
import { whoLabel } from '../who';
import { loadFailedLine } from '../driveRefusal';
import { EntryGlyph } from './EntryGlyph';
import { EntryName } from './EntryName';
import { RowsSkeleton } from './RowsSkeleton';
import { PaneFrame } from './PaneFrame';

const DAY_MS = 86_400_000;
/** Trash items read at a time; the API answers at most 1000 and pages by limit alone. */
export const TRASH_PAGE = 100;
export const TRASH_MAX = 1000;

/**
 * What an item holds beyond its top entry. A folder counts what went with
 * it; a file with company is a burst of deletes by one actor, filed as one
 * item, whose other entries the API does not name.
 */
function groupNote(item: DriveTrashItem, t: (key: string, opts?: Record<string, unknown>) => string): string | null {
  if (item.entries <= 1) return null;
  return item.entry.kind === 'folder'
    ? t('drive:trash.items', { count: item.entries })
    : t('drive:trash.andMore', { count: item.entries - 1 });
}

function TrashRow({ item, trashDays, onRestored }: {
  item: DriveTrashItem;
  trashDays: number;
  onRestored: (path: string, kind: 'file' | 'folder') => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { actions, here } = useDriveContext();
  const [confirming, setConfirming] = useState(false);
  // In a space others share, who deleted it; a personal space's trash is all its owner's.
  const by = here.shared && item.deleter ? whoLabel(t, { kind: 'person', ...item.deleter }) : null;
  const busy = actions.pending.restore === item.trash_id || actions.pending.purge === item.trash_id;
  const { entry } = item;
  const daysLeft = Math.max(0, Math.ceil((Date.parse(item.deleted_at) + trashDays * DAY_MS - now) / DAY_MS));
  // Where it was, named as the crumbs name it: the root is the space's.
  const from = parentOf(entry.path) || here.title;

  const restore = async () => {
    const top = await actions.restoreFromTrash(item);
    if (top) onRestored(top.path, top.kind);
  };

  const purge = async () => {
    if (!(await actions.purge(item))) setConfirming(false);
  };

  return (
    <li className="drive-trash-item">
      <div className="drive-trash-row">
        <EntryGlyph name={entry.name} folder={entry.kind === 'folder'} className="drive-row-icon" />
        <div className="drive-trash-text">
          <EntryName name={entry.name} folder={entry.kind === 'folder'} className="drive-row-name" />
          <span className="drive-row-sub">
            {[
              t('drive:trash.from', { folder: from }),
              groupNote(item, t),
              <span key="when" title={formatTimestamp(item.deleted_at, locale)}>
                {by
                  ? t('drive:trash.deletedBy', { when: relativeTime(item.deleted_at, locale, now), who: by })
                  : t('drive:trash.deleted', { when: relativeTime(item.deleted_at, locale, now) })}
              </span>,
              daysLeft <= 1 ? t('drive:trash.removedSoon') : t('drive:trash.removedIn', { count: daysLeft }),
            ].filter(Boolean).map((part, i) => (
              <span key={i}>{i > 0 && ' · '}{part}</span>
            ))}
          </span>
        </div>
        <div className="drive-trash-actions">
          {/* What was unpublished goes back only by publishing it again. */}
          {here.allows.change && (
            <HeaderButton icon={RotateCcw} onClick={() => void restore()} disabled={busy}>
              {t('drive:actions.restore')}
            </HeaderButton>
          )}
          {here.manages && (
            <HeaderButton variant="ghost" onClick={() => setConfirming(true)} disabled={busy} aria-label={t('drive:trash.purgeOne', { name: entry.name })}>
              {t('drive:trash.purge')}
            </HeaderButton>
          )}
        </div>
      </div>
      {confirming && (
        <ConfirmStrip
          message={t('drive:trash.purgeConfirm', { name: entry.name })}
          confirmLabel={t('drive:trash.purge')}
          cancelLabel={t('common.cancel')}
          pending={busy}
          onConfirm={() => void purge()}
          onCancel={() => setConfirming(false)}
        />
      )}
    </li>
  );
}

/** The trash: what was deleted, when it goes for good, and the way back. */
export function DriveTrash({ trashDays, trashBytes, onRestored }: {
  /** The space's retention, from `/spaces`. */
  trashDays: number;
  /** Bytes only the trash holds, which the allowance does not count; null where the server does not say. */
  trashBytes: number | null;
  onRestored: (path: string, kind: 'file' | 'folder') => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { here, actions, go } = useDriveContext();
  const knowledge = !!here.space && isKnowledgeBase(here.space);
  const [limit, setLimit] = useState(TRASH_PAGE);
  const spaces = useDriveSpaces();
  const { data, isLoading, isFetching, isPlaceholderData, error, refetch } = useDriveTrash(here.ref, limit);
  const items = data?.items;
  const [confirmEmpty, setConfirmEmpty] = useState(false);

  const empty = async () => {
    if (!(await actions.purge())) return;
    setConfirmEmpty(false);
    setLimit(TRASH_PAGE);
  };

  let body: React.ReactNode;
  // The trash is read once the spaces name the one in view; until then it is
  // loading, not empty, and a failed spaces read is this view's failure too.
  if (spaces.error) body = <ListError onRetry={() => void spaces.refetch()}>{loadFailedLine(spaces.error, t)}</ListError>;
  else if (error) body = <ListError onRetry={() => void refetch()}>{loadFailedLine(error, t)}</ListError>;
  else if (spaces.isPending || isLoading) body = <RowsSkeleton rows={4} compact />;
  else if (!items?.length) body = <EmptyState message={t('drive:trash.none', { count: trashDays })} />;
  else {
    body = (
      <>
        <ul className="drive-trash-list">
          {items.map((item) => (
            <TrashRow key={item.trash_id} item={item} trashDays={trashDays} onRestored={onRestored} />
          ))}
        </ul>
        {data?.more && (
          <div className="drive-more">
            {limit < TRASH_MAX ? (
              <HeaderButton
                variant="ghost"
                disabled={isFetching && isPlaceholderData}
                onClick={() => setLimit((n) => Math.min(TRASH_MAX, n + TRASH_PAGE))}
              >
                {t('drive:loadMore')}
              </HeaderButton>
            ) : (
              <span className="drive-row-sub">{t('drive:trash.newestOnly', { count: TRASH_MAX })}</span>
            )}
          </div>
        )}
      </>
    );
  }

  return (
    <PaneFrame
      className="drive-trash"
      title={here.several ? t('drive:spaces.trashOf', { space: here.title }) : t('drive:trash.title')}
      // Leaving a knowledge base's trash lands on the base's own view, not a listing of its files.
      back={{ label: knowledge ? t('drive:backToKnowledge') : t('drive:backToDrive'), onClick: () => go({}) }}
      actions={here.manages && !!items?.length && (
        <HeaderButton icon={Trash2} onClick={() => setConfirmEmpty(true)}>{t('drive:trash.empty')}</HeaderButton>
      )}
      below={(
        <>
          <p className="drive-subtitle">
            {!here.allows.change
              ? t('drive:trash.descriptionKnowledge', { count: trashDays })
              : trashBytes !== null && !!items?.length
              // A team's or the organization's trash is held to what the organization shares, not the person's own.
              ? t('drive:trash.descriptionHolding', {
                  count: trashDays,
                  size: formatBytes(trashBytes, locale),
                  org: here.orgName,
                  context: allowanceContext(here.sharesAllowance),
                })
              : t('drive:trash.description', { count: trashDays })}
          </p>
          {!here.manages && here.space && (
            <p className="drive-subtitle">
              {t(here.space.kind === 'team' ? 'drive:trash.adminsOnly' : 'drive:trash.expiresOnly')}
            </p>
          )}
          {confirmEmpty && (
            <ConfirmStrip
              message={data?.more ? t('drive:trash.emptyConfirmAll') : t('drive:trash.emptyConfirm', { count: items?.length ?? 0 })}
              confirmLabel={t('drive:trash.empty')}
              cancelLabel={t('common.cancel')}
              pending={actions.pending.purge === 'all'}
              onConfirm={() => void empty()}
              onCancel={() => setConfirmEmpty(false)}
            />
          )}
        </>
      )}
    >
      <div className="drive-pane-pad">{body}</div>
    </PaneFrame>
  );
}
