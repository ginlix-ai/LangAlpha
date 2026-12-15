import type { CatalogItemDetail, CatalogItemSummary, CatalogList } from '@/types/orgCatalog';

export function summary(overrides: Partial<CatalogItemSummary> = {}): CatalogItemSummary {
  return {
    item_id: 'i-1',
    kind: 'skill',
    name: 'dcf-model',
    description: 'Discounted cash flow, the house way',
    live_version: 3,
    draft_version: null,
    last_version: 3,
    audience: { org: true, teams: [] },
    reaches_me: true,
    maintainer: false,
    waiting: false,
    shadows_own: false,
    may_publish: false,
    live_note: 'Uses the new WACC sheet',
    live_published_at: '2026-12-10T00:00:00Z',
    updated_at: '2026-12-10T00:00:00Z',
    ...overrides,
  };
}

export function list(overrides: Partial<CatalogList> = {}): CatalogList {
  return { items: [summary()], can_publish: true, deployer: { org: false, teams: [] }, ...overrides };
}

export function detail(overrides: Partial<CatalogItemDetail> = {}): CatalogItemDetail {
  return {
    ...summary(),
    draft_version: 4,
    last_version: 4,
    versions: [
      { version: 4, note: 'Adds a sensitivity table', publisher_name: 'Mia', published_at: '2026-12-11T00:00:00Z', content_hash: 'sha256:d', file_count: 3, archive_bytes: 4096, live: false, draft: true },
      { version: 3, note: 'Uses the new WACC sheet', publisher_name: 'Mia', published_at: '2026-12-10T00:00:00Z', content_hash: 'sha256:c', file_count: 2, archive_bytes: 2048, live: true, draft: false },
      { version: 2, note: 'Fixes the terminal value', publisher_name: 'Ada', published_at: '2026-12-01T00:00:00Z', content_hash: 'sha256:b', file_count: 2, archive_bytes: 2000, live: false, draft: false },
    ],
    maintainers: [
      { user_id: 'u-mia', name: 'Mia', email: 'mia@northfield.com' },
      { user_id: 'u-ada', name: 'Ada', email: 'ada@northfield.com' },
    ],
    requests: [],
    rights: { publish: false, deploy_org: false, deploy_teams: [], manage_maintainers: false },
    ...overrides,
  };
}
