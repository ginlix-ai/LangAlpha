/**
 * The organization catalog: skills an organization keeps in versions, each
 * delivered to the audience its deployers set. A version never changes once
 * written; an item has at most one live version and at most one draft.
 * The shapes are the server's (`src/server/app/org_catalog.py`).
 */

export interface CatalogTeam {
  id: string;
  name: string;
}

/** Who an item reaches: the whole organization, and or a set of teams. */
export interface CatalogAudience {
  org: boolean;
  teams: CatalogTeam[];
}

export interface CatalogItemSummary {
  item_id: string;
  kind: 'skill';
  /** The skill's name, which never changes. */
  name: string;
  description: string;
  live_version: number | null;
  /** Null unless the viewer may see drafts. */
  draft_version: number | null;
  last_version: number;
  audience: CatalogAudience;
  /** Its live version reaches the viewer's agent. */
  reaches_me: boolean;
  maintainer: boolean;
  /** Has a version and no audience, or an open request: a deployer's turn. */
  waiting: boolean;
  /** It takes the place of a skill of the viewer's own by the same name. */
  shadows_own: boolean;
  /** The viewer maintains it or is an organization admin: they may publish to it. */
  may_publish: boolean;
  live_note: string | null;
  live_published_at: string | null;
  updated_at: string;
}

export interface CatalogVersion {
  version: number;
  note: string;
  publisher_name: string | null;
  published_at: string;
  content_hash: string;
  file_count: number;
  archive_bytes: number;
  live: boolean;
  draft: boolean;
}

export interface CatalogMaintainer {
  user_id: string;
  name: string | null;
  email: string | null;
}

/** A maintainer's ask for an audience, open until a deployer settles it. */
export interface CatalogRequest {
  request_id: string;
  org: boolean;
  teams: CatalogTeam[];
  note: string;
  requested_by_name: string | null;
  requested_at: string;
}

/** What the viewer may do to one item. */
export interface CatalogRights {
  /** Publish, make live, discard the draft, unpublish, ask for an audience. */
  publish: boolean;
  /** May set "Whole organization". */
  deploy_org: boolean;
  /** The teams the viewer may add or remove. */
  deploy_teams: CatalogTeam[];
  manage_maintainers: boolean;
}

export interface CatalogItemDetail extends CatalogItemSummary {
  versions: CatalogVersion[];
  maintainers: CatalogMaintainer[];
  requests: CatalogRequest[];
  rights: CatalogRights;
}

export interface CatalogList {
  items: CatalogItemSummary[];
  /** The organization's rules let the viewer publish a new item. */
  can_publish: boolean;
  /** What audiences the viewer may set anywhere: the whole organization, the teams they admin. */
  deployer: { org: boolean; teams: CatalogTeam[] };
}

export type CatalogEventAction =
  | 'published'
  | 'version_published'
  | 'draft_published'
  | 'made_live'
  | 'unpublished'
  | 'draft_discarded'
  | 'audience_changed'
  | 'maintainer_added'
  | 'maintainer_removed'
  | 'audience_requested'
  | 'request_dismissed'
  | 'moved';

export interface CatalogEvent {
  /** A string the client may not know yet: a newer server's action. */
  action: CatalogEventAction | (string & {});
  actor_name: string | null;
  version: number | null;
  detail: Record<string, unknown>;
  at: string;
}

/** Why a file of a comparison has no diff: not text, over the per-file bounds, or past the comparison's size cap. */
export type CatalogOmitted = 'binary' | 'too_large' | 'cap';

/**
 * One file two versions of a skill differ in, as the skill page's compare
 * and a held publish or make-live both carry it.
 */
export interface CatalogFileChange {
  path: string;
  change: 'added' | 'removed' | 'changed';
  /**
   * A unified diff; empty when the text did not change (only the executable
   * bit did) or both sides are empty; null when `omitted` says why.
   */
  diff: string | null;
  /** A string the client may not know yet: a newer server's reason. */
  omitted: CatalogOmitted | (string & {}) | null;
  /** The executable bit turned on (also for an added executable file) or off; null when it did not change. */
  mode: '+x' | '-x' | null;
}

export interface CatalogPublishInput {
  skill_name: string;
  workspace_id?: string | null;
  note: string;
  draft: boolean;
  expected_last_version?: number;
}

export interface CatalogPublishResult {
  item: CatalogItemSummary;
  version: number;
  created: boolean;
}
