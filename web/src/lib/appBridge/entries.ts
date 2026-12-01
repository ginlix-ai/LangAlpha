import { queryKeys } from '@/lib/queryKeys';
import type { BridgeParams, BridgeRead, MethodEntry, ReadEntry, StreamEntry } from '@/packs/slots/bridge';
import type { Scope } from './protocol';

// How a method is written, base's or a pack's. Apart from the registry
// (`methods.ts`), which imports every pack's methods, so a pack's table can
// import these without a cycle.

/** A request the page refuses as malformed, answered `bad_request`. */
export class BadRequest extends Error {}

type Row = Record<string, unknown>;

const isRow = (v: unknown): v is Row => typeof v === 'object' && v !== null;

/** The list under `key` in a response the api layer leaves untyped, keeping only its objects. */
export function listOf(data: unknown, key: string): Row[] {
  const list = isRow(data) ? data[key] : undefined;
  return Array.isArray(list) ? list.filter(isRow) : [];
}

/** A page's `limit`, whole and within bounds; anything that is not a number reads as the fallback. */
export function limit(params: BridgeParams, fallback: number, max: number): number {
  const n = Number(params.limit ?? fallback);
  return Number.isFinite(n) ? Math.min(Math.max(Math.trunc(n), 1), max) : fallback;
}

export const str = (v: unknown): string | null => (typeof v === 'string' && v ? v : null);

/**
 * A read reused across requests for `staleTime`, keyed on its checked
 * arguments so two spellings of one request share an answer. Every app on the
 * page asks through the one query cache.
 */
export function cached<A>(
  method: string,
  staleTime: number,
  parse: (params: BridgeParams) => A,
  run: (args: A) => Promise<unknown>,
): BridgeRead {
  return (params, queryClient) => {
    const args = parse(params);
    return queryClient.fetchQuery({ queryKey: queryKeys.appBridge.method(method, args), queryFn: () => run(args), staleTime });
  };
}

export const read = (scope: Scope, run: BridgeRead): ReadEntry => ({ scope, kind: 'read', run });

/**
 * A stream's entry as the bridge holds it. Its arguments are its own: the
 * bridge only carries what `parse` returns to `first` and the pump.
 */
export function stream<A>(entry: Omit<StreamEntry<A>, 'kind'>): MethodEntry {
  const held: StreamEntry<A> = { ...entry, kind: 'stream' };
  return held as unknown as StreamEntry<unknown>;
}
