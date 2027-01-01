import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ConfirmStrip, TagBadge } from '@/components/mcp/McpPrimitives';
import { useLocale } from '@/hooks/useLocale';
import { useDiscardCatalogDraft, useMakeCatalogVersionLive } from '@/hooks/useOrgCatalog';
import { formatBytes, mediumDate } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { VersionsNow } from '@/api/orgCatalog';
import type { CatalogItemDetail, CatalogVersion } from '@/types/orgCatalog';
import { OrgVerb } from './OrgVerb';

/** A verb the user is confirming, with the item as it stood when they chose it. */
type Pending = { kind: 'live' | 'discard'; version: number; seen: VersionsNow } | null;

/**
 * An item's versions, newest first: each with its note, who published it and
 * when, and a Live or Draft mark. A maintainer makes the draft live, discards
 * it, or rolls the item back to an earlier version; a rollback asks first,
 * since every member in the audience gets that version on their next turn.
 */
export function VersionList({ item, onCompare }: { item: CatalogItemDetail; onCompare: (version: number) => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const makeLive = useMakeCatalogVersionLive();
  const discard = useDiscardCatalogDraft();
  const [asking, setAsking] = useState<Pending>(null);
  const can = item.rights.publish;
  const busy = makeLive.isPending || discard.isPending;

  function run(p: NonNullable<Pending>) {
    const done = { onSuccess: () => setAsking(null) };
    if (p.kind === 'discard') discard.mutate({ itemId: item.item_id, version: p.version }, done);
    else makeLive.mutate({ itemId: item.item_id, version: p.version, expected: p.seen }, done);
  }

  // Back to a version older than the live one; anything newer is a promotion.
  const rollback = (version: number) => item.live_version !== null && version < item.live_version;

  function confirmText(p: NonNullable<Pending>): string {
    if (p.kind === 'discard') return t('plugins:orgCatalog.versions.discardConfirm', { v: p.version });
    if (rollback(p.version)) return t('plugins:orgCatalog.versions.rollbackConfirm', { v: p.version });
    return t('plugins:orgCatalog.versions.promoteConfirm', { v: p.version });
  }

  const ask = (kind: 'live' | 'discard', version: number) =>
    setAsking({ kind, version, seen: { live_version: item.live_version, draft_version: item.draft_version } });

  function verbs(v: CatalogVersion) {
    if (!can || v.live) return null;
    if (v.draft) {
      return (
        <>
          <OrgVerb disabled={busy} onClick={() => ask('live', v.version)}>
            {t('plugins:orgCatalog.versions.makeLive')}
          </OrgVerb>
          <OrgVerb disabled={busy} onClick={() => ask('discard', v.version)}>
            {t('plugins:orgCatalog.versions.discard')}
          </OrgVerb>
        </>
      );
    }
    return (
      <OrgVerb disabled={busy} onClick={() => ask('live', v.version)}>
        {rollback(v.version)
          ? t('plugins:orgCatalog.versions.rollBack')
          : t('plugins:orgCatalog.versions.makeLive')}
      </OrgVerb>
    );
  }

  return (
    <ol className="org-versions">
      {item.versions.map((v) => (
        <li key={v.version} className={cn('org-version', v.live && 'is-live')} data-testid={`org-version-${v.version}`}>
          <div className="org-version-head">
            <span className="org-version-num">v{v.version}</span>
            {v.live && <TagBadge soft>{t('plugins:orgCatalog.versions.live')}</TagBadge>}
            {v.draft && <TagBadge soft>{t('plugins:orgCatalog.versions.draft')}</TagBadge>}
            <span className="org-version-by">
              {t('plugins:orgCatalog.versions.by', {
                name: v.publisher_name ?? t('plugins:orgCatalog.history.someone'),
                date: mediumDate(new Date(v.published_at), locale),
              })}
            </span>
            <span className="org-version-verbs">
              {verbs(v)}
              {item.versions.length > 1 && (
                <OrgVerb onClick={() => onCompare(v.version)}>
                  {t('plugins:orgCatalog.versions.compare')}
                </OrgVerb>
              )}
            </span>
          </div>
          {v.note && <p className="org-version-note">{v.note}</p>}
          <p className="org-version-facts">
            {/* A version moved in from the library has no count. */}
            {v.file_count > 0 && <>{t('plugins:orgCatalog.versions.files', { count: v.file_count })} · </>}
            {formatBytes(v.archive_bytes, locale)}
          </p>
          {asking?.version === v.version && (
            <ConfirmStrip
              message={confirmText(asking)}
              confirmLabel={
                asking.kind === 'discard'
                  ? t('plugins:orgCatalog.versions.discard')
                  : rollback(asking.version)
                    ? t('plugins:orgCatalog.versions.rollBackYes')
                    : t('plugins:orgCatalog.versions.makeLive')
              }
              confirmVariant={asking.kind === 'discard' ? 'destructive' : 'primary'}
              cancelLabel={t('common.cancel')}
              pending={busy}
              onConfirm={() => run(asking)}
              onCancel={() => setAsking(null)}
            />
          )}
        </li>
      ))}
    </ol>
  );
}
