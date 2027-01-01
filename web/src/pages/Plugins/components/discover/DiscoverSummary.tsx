import { Fragment } from 'react';
import { useTranslation } from 'react-i18next';
import { useAccount } from '@/hooks/useAccount';
import { useOrgCatalog, useOrgCatalogEnabled } from '@/hooks/useOrgCatalog';
import { orgWords } from '@/lib/accountRules';
import { useMarketplace } from '@/hooks/usePlugins';
import { inScope, type DiscoverScope } from '../../utils/marketplace';

/**
 * The Discover status line under the page title: how much of the catalog this
 * section shows and how much of it is already installed. Text only; the page
 * header lays it out.
 */
export function DiscoverSummary({ scope }: { scope: DiscoverScope }) {
  const { t } = useTranslation();
  const { data } = useMarketplace();
  const { organizationName } = useAccount();
  const org = useOrgCatalog(useOrgCatalogEnabled() && scope === 'skills').data?.items.length ?? 0;
  if (!data?.configured) return null;
  const entries = data.entries.filter((e) => inScope(e, scope));
  const count = entries.length;
  const installed = entries.filter((e) => e.installed).length;
  const total =
    scope === 'connectors'
      ? t('plugins:discoverPage.vendorCount', { count })
      : scope === 'skills'
        ? t('plugins:discoverPage.collectionCount', { count })
        : t('plugins:discoverPage.catalogCount', { count });
  const parts = [
    // A catalog with none is not worth a zero beside the organization's own.
    count > 0 || org === 0 ? total : null,
    installed > 0 ? t('plugins:discoverPage.installedCount', { count: installed }) : null,
    // Last, being a read of its own: it lands without moving the rest.
    org > 0
      ? orgWords(t, organizationName, 'plugins:discoverPage.orgSkillCount', { count: org })
      : null,
  ].filter((part): part is string => part !== null);
  return parts.map((part, i) => (
    <Fragment key={part}>
      {i > 0 && <span aria-hidden style={{ color: 'var(--color-text-quaternary)' }}>·</span>}
      <span>{part}</span>
    </Fragment>
  ));
}
