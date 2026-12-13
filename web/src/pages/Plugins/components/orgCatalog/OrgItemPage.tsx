import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Undo2 } from 'lucide-react';
import { ConfirmStrip, ListError, ListSkeleton } from '@/components/mcp/McpPrimitives';
import { apiErrorStatus, formatApiErrorDetail } from '@/api/errors';
import { useLocale } from '@/hooks/useLocale';
import { useOrgCatalogItem, useUnpublishCatalogItem } from '@/hooks/useOrgCatalog';
import { mediumDate } from '@/lib/format';
import type { CatalogItemDetail } from '@/types/orgCatalog';
import { useDetailParam } from '../../hooks/useDetailParam';
import {
  DetailAsideBlock,
  DetailCallout,
  DetailFacts,
  DetailHeader,
  DetailPage,
  DetailSection,
  DetailTrailStep,
} from '../DetailPage';
import { SectionLink } from '../surface/Surface';
import { MetaLine, PageButton } from '../pluginsPage/parts';
import { AudienceBlock } from './AudienceBlock';
import { ItemHistory } from './ItemHistory';
import { MaintainersBlock } from './MaintainersBlock';
import { pairFor, standingParts, type ComparePair } from './catalogText';
import { VersionCompare } from './VersionCompare';
import { VersionList } from './VersionList';
import './orgCatalog.css';

/**
 * An item of the organization's catalog, as a page under Skills: its
 * versions with their notes, a comparison of any two, who it reaches, who
 * keeps it and what happened to it. What the viewer may change follows the
 * item's `rights`; everyone else reads it.
 */
export function OrgItemRoute({ itemId }: { itemId: string }) {
  const { t } = useTranslation();
  const { data, isLoading, error, refetch } = useOrgCatalogItem(itemId);
  // A link to an item that is gone, or that the viewer may no longer see,
  // leaves no dead page in the address bar.
  const { close } = useDetailParam('org', () => data ?? null, apiErrorStatus(error) === 404);

  let body: React.ReactNode;
  if (data) body = <OrgItemPage key={data.item_id} item={data} onClose={close} />;
  else if (isLoading) body = <ListSkeleton />;
  else
    body = (
      <ListError>
        {t('plugins:orgCatalog.item.loadFailed')} {formatApiErrorDetail(error, t)}{' '}
        <button type="button" onClick={() => void refetch()} className="underline underline-offset-2">
          {t('common.retry')}
        </button>
      </ListError>
    );
  return (
    <DetailTrailStep label={t('plugins:discoverPage.sectionOrganization')} onClick={close}>
      {body}
    </DetailTrailStep>
  );
}

function OrgItemPage({ item, onClose }: { item: CatalogItemDetail; onClose: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const labelId = useId();
  const unpublish = useUnpublishCatalogItem();
  // The live version the user chose to take down, while they confirm.
  const [confirming, setConfirming] = useState<number | null>(null);
  const [compare, setCompare] = useState<ComparePair | null>(null);
  const live = item.live_version;

  const meta = (
    <MetaLine
      parts={[
        ...standingParts(t, item, locale),
        item.reaches_me && live !== null ? t('plugins:orgCatalog.card.reachesYou') : null,
        item.maintainer ? t('plugins:orgCatalog.card.maintainer') : null,
      ]}
    />
  );

  const footer =
    item.rights.publish && live !== null ? (
      confirming !== null ? (
        <ConfirmStrip
          message={t('plugins:orgCatalog.item.unpublishConfirm', { name: item.name })}
          confirmLabel={t('plugins:orgCatalog.item.unpublish')}
          cancelLabel={t('common.cancel')}
          pending={unpublish.isPending}
          onConfirm={() =>
            unpublish.mutate({ itemId: item.item_id, version: confirming }, { onSuccess: () => setConfirming(null) })
          }
          onCancel={() => setConfirming(null)}
        />
      ) : (
        <div className="pp-verbs">
          <PageButton variant="danger" icon={<Undo2 />} onClick={() => setConfirming(live)}>
            {t('plugins:orgCatalog.item.unpublish')}
          </PageButton>
          <p className="pp-note">{t('plugins:orgCatalog.item.unpublishNote')}</p>
        </div>
      )
    ) : undefined;

  return (
    <DetailPage
      labelId={labelId}
      onClose={onClose}
      crumb={item.name}
      header={
        <DetailHeader
          name={item.name}
          labelId={labelId}
          kind="skill"
          meta={meta}
          description={item.description || undefined}
        />
      }
      lead={
        item.shadows_own ? (
          <DetailCallout tone="quiet" title={t('plugins:orgCatalog.item.shadowsOwnTitle')}>
            {t('plugins:orgCatalog.item.shadowsOwnBody', { name: item.name })}
          </DetailCallout>
        ) : undefined
      }
      aside={
        <>
          <DetailAsideBlock title={t('plugins:orgCatalog.audience.title')}>
            <AudienceBlock item={item} />
          </DetailAsideBlock>
          <DetailAsideBlock title={t('plugins:orgCatalog.maintainers.title')}>
            <MaintainersBlock item={item} />
          </DetailAsideBlock>
          <DetailAsideBlock title={t('plugins:detail.info')}>
            <DetailFacts
              items={[
                [t('plugins:orgCatalog.item.versions'), String(item.last_version)],
                [t('plugins:detail.updated'), mediumDate(new Date(item.updated_at), locale)],
              ]}
            />
          </DetailAsideBlock>
        </>
      }
      footer={footer}
    >
      <DetailSection title={t('plugins:orgCatalog.versions.title')} count={item.versions.length}>
        <VersionList item={item} onCompare={(v) => setCompare(pairFor(item, v))} />
      </DetailSection>
      {compare && (
        <DetailSection
          title={t('plugins:orgCatalog.compare.title')}
          action={<SectionLink onClick={() => setCompare(null)}>{t('common.close')}</SectionLink>}
        >
          <VersionCompare item={item} pair={compare} onChange={setCompare} />
        </DetailSection>
      )}
      <DetailSection title={t('plugins:orgCatalog.history.title')}>
        <ItemHistory itemId={item.item_id} />
      </DetailSection>
    </DetailPage>
  );
}
