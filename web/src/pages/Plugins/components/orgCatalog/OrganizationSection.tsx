import { useTranslation } from 'react-i18next';
import { useOrgCatalog, useOrgCatalogEnabled } from '@/hooks/useOrgCatalog';
import type { CatalogItemSummary } from '@/types/orgCatalog';
import { useSectionNav } from '../../hooks/useSectionNav';
import { LoadFailed } from '../LoadFailed';
import { SurfaceGrid, SurfaceSection } from '../surface/Surface';
import { orgItemsMatching } from './catalogText';
import { OrgItemCard } from './OrgItemCard';
import './orgCatalog.css';

/** Live items first, then the rest; each group by name. */
function byLiveThenName(a: CatalogItemSummary, b: CatalogItemSummary): number {
  return Number(a.live_version === null) - Number(b.live_version === null) || a.name.localeCompare(b.name);
}

/**
 * The organization's catalog on Plugins > Skills > Discover: every item the
 * viewer can see. Someone who sets audiences (an organization admin, or a
 * team's) first sees what waits on them: a new item nobody has deployed yet,
 * or a maintainer's ask for a wider audience.
 *
 * Renders nothing when the catalog is off for the account or empty: it sits
 * beside the plugin catalog, not in place of it. A load that never answered
 * says so, since an empty section would read as an organization with no skills.
 */
export function OrganizationSection({ query = '' }: { query?: string }) {
  const { t } = useTranslation();
  const enabled = useOrgCatalogEnabled();
  const { data, error, refetch } = useOrgCatalog(enabled);
  const { openDetail } = useSectionNav();
  if (!enabled) return null;
  // A failed refetch keeps the answer it had, so only a load that never answered fails here.
  if (!data && error) {
    return <LoadFailed what={t('plugins:loadFailed.orgCatalog')} error={error} onRetry={() => void refetch()} />;
  }
  const items = orgItemsMatching(data?.items ?? [], query);
  if (!data || items.length === 0) return null;

  const deployer = data.deployer.org || data.deployer.teams.length > 0;
  const waiting = deployer ? items.filter((item) => item.waiting) : [];
  const waitingIds = new Set(waiting.map((item) => item.item_id));
  const rest = items.filter((item) => !waitingIds.has(item.item_id)).sort(byLiveThenName);
  const open = (item: CatalogItemSummary) => openDetail({ kind: 'org', name: item.item_id });

  return (
    <>
      {waiting.length > 0 && (
        <SurfaceSection
          title={t('plugins:orgCatalog.waiting.title')}
          count={waiting.length}
          note={t('plugins:orgCatalog.waiting.note')}
          attention
        >
          <SurfaceGrid className="discover-grid">
            {waiting.map((item) => (
              <OrgItemCard key={item.item_id} item={item} deploy onOpen={() => open(item)} />
            ))}
          </SurfaceGrid>
        </SurfaceSection>
      )}
      {rest.length > 0 && (
        <SurfaceSection title={t('plugins:discoverPage.sectionOrganization')} count={rest.length}>
          <SurfaceGrid className="discover-grid">
            {rest.map((item) => (
              <OrgItemCard key={item.item_id} item={item} onOpen={() => open(item)} />
            ))}
          </SurfaceGrid>
        </SurfaceSection>
      )}
    </>
  );
}
