import { useTranslation } from 'react-i18next';
import { TagBadge } from '@/components/mcp/McpPrimitives';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { BrandMark } from '@/pages/ChatAgent/components/mcp/BrandMark';
import type { CatalogItemSummary } from '@/types/orgCatalog';
import { MetaLine } from '../pluginsPage/parts';
import { CellAction, CellState } from '../surface/Surface';
import { isRecent, standingParts } from './catalogText';

/**
 * One item of the organization's catalog on Discover, drawn as a catalog
 * card: the skill's name, two lines of what it does, where it stands (its
 * live version, who it reaches) and whether that includes the viewer. A version made live lately
 * says what changed, in its publisher's note. The card opens the item's page.
 *
 * In the Waiting for you strip the same card carries a Deploy action, which
 * opens the page where the audience is set.
 */
export function OrgItemCard({
  item,
  onOpen,
  deploy = false,
}: {
  item: CatalogItemSummary;
  onOpen: () => void;
  /** A deployer's card in the waiting strip. */
  deploy?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const live = item.live_version;
  // A first version is no update: its note says what the skill is, which the description already does.
  const recent = live !== null && live > 1 && !!item.live_note && isRecent(item.live_published_at, now);

  let trailing: React.ReactNode = null;
  let why: string | null = null;
  if (deploy) {
    trailing = <CellAction onClick={onOpen}>{t('plugins:orgCatalog.card.deploy')}</CellAction>;
    // A deployer reads why it waits: "No audience yet" says so already, else
    // a maintainer asked for a wider one.
    if (item.audience.org || item.audience.teams.length > 0) why = t('plugins:orgCatalog.card.asked');
  } else if (live !== null) {
    why = item.reaches_me ? t('plugins:orgCatalog.card.reachesYou') : t('plugins:orgCatalog.card.notForYou');
    if (item.reaches_me) trailing = <CellState state="on" label={why} />;
  }

  return (
    <article className="discover-card" data-testid={`org-item-${item.item_id}`}>
      <div className="surface-cell-mark">
        <BrandMark name={item.name} kind="skill" size="md" />
      </div>
      <div className="surface-cell-text">
        <div className="surface-cell-l1">
          <button type="button" className="surface-cell-open" onClick={onOpen}>
            <span className="surface-cell-name">{item.name}</span>
          </button>
          {item.maintainer && <TagBadge soft>{t('plugins:orgCatalog.card.maintainer')}</TagBadge>}
        </div>
        {item.description && <p className="surface-cell-l2 is-two discover-card-desc">{item.description}</p>}
        {recent && (
          <p className="surface-cell-l2 org-card-note">
            {t('plugins:orgCatalog.card.updated', {
              when: relativeTime(item.live_published_at, locale, now),
              note: item.live_note,
            })}
          </p>
        )}
        <div className="discover-meta">
          <MetaLine parts={[...standingParts(t, item, locale), why]} />
        </div>
      </div>
      {trailing && <div className="surface-cell-end">{trailing}</div>}
    </article>
  );
}
