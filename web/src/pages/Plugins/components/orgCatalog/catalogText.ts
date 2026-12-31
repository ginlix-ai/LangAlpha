import type { TFunction } from 'i18next';
import { apiErrorDetailMessage, apiErrorObject, apiErrorStatus } from '@/api/errors';
import { formatList } from '@/lib/format';
import type {
  CatalogAudience,
  CatalogEvent,
  CatalogItemDetail,
  CatalogItemSummary,
  CatalogTeam,
} from '@/types/orgCatalog';
import { matchesFilter } from '../../utils/groupOrigins';

/** The words for an item in the catalog, shared by its card, its page and the publish row. */

/** How long a live version's note stays on its card: what changed lately is news, not history. */
export const RECENT_NOTE_DAYS = 14;

export function isRecent(at: string | null, now: number): boolean {
  if (!at) return false;
  const when = Date.parse(at);
  return Number.isFinite(when) && now - when < RECENT_NOTE_DAYS * 86_400_000;
}

function teamNames(t: TFunction, teams: readonly CatalogTeam[], locale: string): string {
  const names = teams.map((team) => team.name || t('plugins:orgCatalog.audience.unnamedTeam'));
  if (names.length <= 2) return formatList(names, locale);
  return t('plugins:orgCatalog.audience.teamsMore', { first: names[0], count: names.length - 1 });
}

/** "Whole organization", "Research and Credit", or "No audience yet". */
export function audienceLabel(t: TFunction, audience: CatalogAudience, locale: string): string {
  if (audience.org) return t('plugins:orgCatalog.audience.org');
  if (audience.teams.length === 0) return t('plugins:orgCatalog.audience.none');
  return teamNames(t, audience.teams, locale);
}

/** Where an item stands, for a `MetaLine`: its live version or that none is,
 *  its draft, and who it reaches. */
export function standingParts(t: TFunction, item: CatalogItemSummary, locale: string): Array<string | null> {
  return [
    item.live_version !== null
      ? t('plugins:orgCatalog.item.liveVersion', { v: item.live_version })
      : t('plugins:orgCatalog.card.notLive'),
    item.draft_version !== null ? t('plugins:orgCatalog.item.draftVersion', { v: item.draft_version }) : null,
    audienceLabel(t, item.audience, locale),
  ];
}

/** What one entry of an item's history says happened. */
export function eventText(t: TFunction, event: CatalogEvent, locale: string): string {
  const who = event.actor_name?.trim() || t('plugins:orgCatalog.history.someone');
  const v = event.version ?? 0;
  const d = event.detail;
  const str = (key: string) => (typeof d[key] === 'string' ? (d[key] as string) : '');
  switch (event.action) {
    case 'published':
      return t('plugins:orgCatalog.history.published', { who, v });
    case 'version_published':
      return t('plugins:orgCatalog.history.versionPublished', { who, v });
    case 'draft_published':
      return t('plugins:orgCatalog.history.draftPublished', { who, v });
    case 'made_live':
      return d.rollback === true
        ? t('plugins:orgCatalog.history.rolledBack', { who, v })
        : t('plugins:orgCatalog.history.madeLive', { who, v });
    case 'unpublished':
      return t('plugins:orgCatalog.history.unpublished', { who });
    case 'draft_discarded':
      return t('plugins:orgCatalog.history.draftDiscarded', { who, v });
    case 'audience_changed': {
      const after = d.after as Partial<{ org: boolean; teams: CatalogTeam[] }> | undefined;
      const audience = after ? audienceLabel(t, { org: !!after.org, teams: after.teams ?? [] }, locale) : '';
      return audience
        ? t('plugins:orgCatalog.history.audienceChangedTo', { who, audience })
        : t('plugins:orgCatalog.history.audienceChanged', { who });
    }
    case 'maintainer_added':
      return t('plugins:orgCatalog.history.maintainerAdded', { who, name: str('name') || str('email') || '?' });
    case 'maintainer_removed':
      return t('plugins:orgCatalog.history.maintainerRemoved', { who, name: str('name') || str('email') || '?' });
    case 'audience_requested':
      return t('plugins:orgCatalog.history.audienceRequested', { who });
    case 'request_dismissed':
      return t('plugins:orgCatalog.history.requestDismissed', { who });
    case 'moved':
      return t('plugins:orgCatalog.history.moved');
    default:
      return t('plugins:orgCatalog.history.other', { who });
  }
}

/** Why a publish was refused, in words a person reads. */
export function publishRefusal(t: TFunction, err: unknown, locale: string): string {
  const detail = apiErrorObject(err);
  switch (detail?.type) {
    case 'not_maintainer': {
      const names = Array.isArray(detail.maintainers)
        ? detail.maintainers.filter((n): n is string => typeof n === 'string' && n.trim() !== '')
        : [];
      return names.length > 0
        ? t('plugins:orgCatalog.publish.notMaintainer', { names: formatList(names, locale) })
        : t('plugins:orgCatalog.publish.notMaintainerUnnamed');
    }
    case 'name_taken':
      return t('plugins:orgCatalog.publish.nameTaken');
    case 'unchanged':
      return t('plugins:orgCatalog.publish.unchanged');
    case 'changed':
      return typeof detail.last_version === 'number'
        ? t('plugins:orgCatalog.publish.changed', { v: detail.last_version })
        : t('plugins:orgCatalog.publish.changedUnnumbered');
    case 'plugin_skill':
      return t('plugins:orgCatalog.publish.pluginSkill');
    case 'policy_denied':
      return detail.set_by === 'organization'
        ? t('plugins:orgCatalog.publish.policyOrganization')
        : t('plugins:orgCatalog.publish.policyDeployment');
  }
  return apiErrorDetailMessage(err, t) ?? t('plugins:orgCatalog.publish.failed');
}

/** Why an action on an item's page was refused: a right lost, the item moved, or the server's own words. */
export function actionRefusal(t: TFunction, err: unknown): string {
  const detail = apiErrorObject(err);
  if (detail?.type === 'not_a_maintainer') return t('plugins:orgCatalog.maintainers.notOne');
  if (detail?.type === 'not_found' || apiErrorStatus(err) === 404) return t('plugins:orgCatalog.item.gone');
  if (detail?.type === 'last_maintainer') return t('plugins:orgCatalog.maintainers.lastOne');
  if (detail?.type === 'not_in_org') return t('plugins:orgCatalog.maintainers.notFound');
  if (detail?.type === 'audience_changed') return t('plugins:orgCatalog.audience.changed');
  if (detail?.type === 'changed') return t('plugins:orgCatalog.item.changed');
  if (apiErrorStatus(err) === 403) return t('plugins:orgCatalog.item.forbidden');
  return apiErrorDetailMessage(err, t) ?? t('plugins:orgCatalog.item.failed');
}

/** Two versions to compare, older first. */
export interface ComparePair {
  from: number;
  to: number;
}

/** The pair a Compare on `version` opens: that version against the newest
 *  (the draft, else the live one), or, on the newest itself, against the one before. */
export function pairFor(item: CatalogItemDetail, version: number): ComparePair {
  const newest = item.draft_version ?? item.live_version ?? item.last_version;
  const other = version === newest ? (item.versions.find((v) => v.version < version)?.version ?? version) : newest;
  return { from: Math.min(version, other), to: Math.max(version, other) };
}

/** The items the page's search leaves, by name or what they do. */
export function orgItemsMatching(items: readonly CatalogItemSummary[], query: string): CatalogItemSummary[] {
  return items.filter((item) => matchesFilter(query, item.name, item.description));
}
