import packs from 'virtual:packs/bridge';
import { mergeLookup } from '@/packs/merge';
import { PackClash } from '@/packs/types';
import { BUILD_PACKS, ownerOffered, type OfferedPacks } from '@/packs/offered';
import type { BridgeRead, MethodEntry } from '@/packs/slots/bridge';
import { recentThreadsQuery } from '@/pages/ChatAgent/utils/threadQueries';
import { limit, listOf, read, str } from './entries';
import { SCOPES, type ThreadItem } from './protocol';

export type { MethodEntry } from '@/packs/slots/bridge';

/** Through the recent-threads widget's own query, so a thread the user just renamed or started shows here too. */
const readThreads: BridgeRead = async (params, queryClient) => {
  const count = limit(params, 10, 50);
  const data: unknown = await queryClient.fetchQuery(recentThreadsQuery(count));
  return listOf(data, 'threads').map((t): ThreadItem => ({
    id: String(t.thread_id),
    title: String(t.title ?? ''),
    workspaceId: String(t.workspace_id),
    updatedAt: str(t.updated_at),
  }));
};

/**
 * Base's methods, the scope that gates each, and whether a `req` or a `sub`
 * calls it. A pack adds its own (`bridge`). The kit names these too (pinned
 * by `tests/unit/plugins/test_dashboard_kit_protocol.py`).
 */
const BASE_METHODS = {
  'threads.recent': read('threads', readThreads),
} as const satisfies Record<string, MethodEntry>;

for (const { pack, part } of packs) {
  for (const [name, entry] of Object.entries(part.methods ?? {})) {
    if (!SCOPES.includes(entry.scope)) {
      throw new PackClash(`${pack} gates the method "${name}" on the scope "${entry.scope}", which nothing holds`);
    }
  }
}

/** Every method an app may call in this build, listed in the order of the scopes that gate them. */
export const METHODS: Readonly<Record<string, MethodEntry>> = Object.fromEntries(
  Object.entries(mergeLookup('bridge methods', BASE_METHODS, packs.map(({ pack, part }) => ({ pack, entries: part.methods }))))
    .sort(([, a], [, b]) => SCOPES.indexOf(a.scope) - SCOPES.indexOf(b.scope)),
);

const METHOD_OWNERS: ReadonlyMap<string, string> = new Map(
  packs.flatMap(({ pack, part }) => Object.keys(part.methods ?? {}).map((name) => [name, pack] as const)),
);

/**
 * The method a frame named, by own key only (`toString` names nothing), with
 * these packs offered: a pack's is unknown where the server does not run it.
 */
export function methodEntry(name: string, offered: OfferedPacks = BUILD_PACKS): MethodEntry | null {
  if (!Object.hasOwn(METHODS, name) || !ownerOffered(METHOD_OWNERS.get(name), offered)) return null;
  return METHODS[name] ?? null;
}
