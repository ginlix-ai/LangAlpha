import { provenanceDisplayKey, type ProvenanceRecord } from '@/types/chat';
import type { ProvenanceSourceType } from '@/types/sse';

/** Stable display order of source-type groups. */
const GROUP_ORDER: ProvenanceSourceType[] = [
  'web_search',
  'web_fetch',
  'sec_filing',
  'market_data',
  'mcp_tool',
  'file_read',
  'memo_read',
  'memory_read',
];

/** hostname (sans leading www.) for URL identifiers; '' when unparseable. */
export function domainFromUrl(url: string): string {
  try {
    return new URL(url).hostname.replace(/^www\./, '');
  } catch {
    return '';
  }
}

export interface SourceRowData {
  /** Stable key for React (representative record_id, or dedup key fallback). */
  key: string;
  /** Representative record (the first seen) — drives the row label/icon. */
  record: ProvenanceRecord;
  /** Every record sharing this row's (source_type, identifier), in arrival
   *  order. A single ticker can collect several data products here; the row
   *  becomes a deck of one card per distinct access. */
  records: ProvenanceRecord[];
}

export interface SourceGroup {
  type: ProvenanceSourceType;
  rows: SourceRowData[];
}

/** The search query captured on a web_search record (its `args.query`), if any. */
export function queryText(record: ProvenanceRecord): string {
  const q = record.args?.query;
  return typeof q === 'string' ? q : '';
}

/**
 * Row-grouping key. Two source types collapse beyond plain identifier dedup:
 *  - `web_search`: results from one query share a `tool_call_id`, so a whole
 *    search (20 links) becomes one row labeled by the query.
 *  - `web_fetch`: pages from the same origin collapse into one row labeled by
 *    the domain, so reading several pages off one site doesn't spread into a
 *    wall of rows. A lone page from a domain stays a single (leaf) row.
 * Both fall back to the `(source_type, identifier)` dedup when there's nothing
 * to group under (no tool_call_id/query; an unparseable URL). Note this
 * intentionally diverges from the Sources pill's {@link countDedupedSources}:
 * the pill still counts distinct URLs (how many pages were read), while the
 * panel groups them by search / by site.
 */
function rowKey(record: ProvenanceRecord): string {
  if (record.source_type === 'web_search') {
    const search = record.tool_call_id || queryText(record) || record.identifier;
    return `web_search:${search}`;
  }
  if (record.source_type === 'web_fetch') {
    const domain = domainFromUrl(record.identifier);
    if (domain) return `web_fetch@${domain}`;
  }
  return provenanceDisplayKey(record);
}

/**
 * Group records by `source_type` in {@link GROUP_ORDER}, then collapse to one
 * row per {@link rowKey} (one row per ticker; one row per web search). Records
 * that share a key are NOT dropped — they're collected on the row so it can
 * become a deck of the distinct accesses/results behind it. Unrecognized types
 * are appended so nothing is silently dropped.
 */
export function buildGroups(records?: Record<string, ProvenanceRecord>): SourceGroup[] {
  const all = Object.values(records || {});
  const byType = new Map<ProvenanceSourceType, SourceRowData[]>();
  const rowByKey = new Map<string, SourceRowData>();
  for (const record of all) {
    const dedupKey = rowKey(record);
    const existing = rowByKey.get(dedupKey);
    if (existing) {
      existing.records.push(record);
      continue;
    }
    const row: SourceRowData = {
      key: record.record_id || dedupKey,
      record,
      records: [record],
    };
    rowByKey.set(dedupKey, row);
    const arr = byType.get(record.source_type);
    if (arr) arr.push(row);
    else byType.set(record.source_type, [row]);
  }
  const ordered: SourceGroup[] = [];
  for (const type of GROUP_ORDER) {
    const rows = byType.get(type);
    if (rows && rows.length > 0) ordered.push({ type, rows });
  }
  for (const [type, rows] of byType) {
    if (!GROUP_ORDER.includes(type)) ordered.push({ type, rows });
  }
  return ordered;
}
