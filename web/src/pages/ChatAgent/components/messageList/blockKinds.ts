import chatParts from 'virtual:packs/chat';
import { mergeLookup } from '@/packs/merge';
import type { BlocksByCall, MessageBlockKind } from '@/packs/slots/chat';
import type { PackRenderBlock } from './buildRenderBlocks';
import type { ProjectedMessage } from './turnProjection';
import type { ContentSegmentRecord, MessageRecord, ToolCallProcessRecord } from './types';

/**
 * The packs' kinds by name. A pack's block is always `type: 'pack'` and its
 * kind is read only there, so base's own types are no names to guard.
 */
const KINDS = mergeLookup<MessageBlockKind>(
  'message blocks',
  {},
  chatParts.map(({ pack, part }) => ({ pack, entries: part.blocks })),
);

/** The packs' kinds in the order they register them: the builder walks this on every build, so none costs nothing. */
const PACK_KINDS: readonly (readonly [string, MessageBlockKind])[] = Object.entries(KINDS);
const REPORT_KINDS = PACK_KINDS.filter(([, entry]) => entry.reports);

/** A pack's kind of block by its name; none for one nothing in this build registers. */
export function packBlockKind(kind: string): MessageBlockKind | undefined {
  return Object.hasOwn(KINDS, kind) ? KINDS[kind] : undefined;
}

/** What a message's own build leaves to its turn's report rows, by block kind. */
export type LeftToReports = ReadonlyMap<string, ReadonlySet<string>>;

/** One kind's blocks in a message, by the call each run sits after. */
export interface PackBlockPlan {
  kind: string;
  entry: MessageBlockKind;
  byCall: BlocksByCall<object>;
}

/** The pack blocks a message's calls make, one plan per kind that makes any; null when none does. */
export function planPackBlocks(
  segments: readonly ContentSegmentRecord[],
  toolCallProcesses: Readonly<Record<string, ToolCallProcessRecord | undefined>>,
  left: LeftToReports | undefined,
): PackBlockPlan[] | null {
  let plans: PackBlockPlan[] | null = null;
  for (const [kind, entry] of PACK_KINDS) {
    const byCall = entry.plan(segments, toolCallProcesses, left?.get(kind));
    if (byCall) (plans ??= []).push({ kind, entry, byCall });
  }
  return plans;
}

/** The pack blocks a list's report rows draw, and what each message leaves to them. */
export interface PackReportBlocks {
  byReport: ReadonlyMap<string, readonly PackRenderBlock[]>;
  leftByMessage: ReadonlyMap<MessageRecord, LeftToReports>;
}

const NO_REPORT_BLOCKS: PackReportBlocks = { byReport: new Map(), leftByMessage: new Map() };

/**
 * Every kind's report blocks over the list. A turn's messages leave what a
 * report row draws to it, with the same sets on every read, or the projection
 * cache would answer one reader with another's build.
 */
export function planReportBlocks(projected: readonly ProjectedMessage[]): PackReportBlocks {
  let byReport: Map<string, PackRenderBlock[]> | null = null;
  let leftByMessage: Map<MessageRecord, Map<string, ReadonlySet<string>>> | null = null;
  for (const [kind, entry] of REPORT_KINDS) {
    const plan = entry.reports!(projected);
    if (!plan) continue;
    byReport ??= new Map();
    for (const [id, cards] of plan.byReport) {
      const blocks = byReport.get(id) ?? [];
      for (const card of cards) blocks.push({ type: 'pack', kind, key: entry.key(card), card });
      byReport.set(id, blocks);
    }
    leftByMessage ??= new Map();
    for (const [message, keys] of plan.leftByMessage) {
      const left = leftByMessage.get(message) ?? new Map<string, ReadonlySet<string>>();
      left.set(kind, keys);
      leftByMessage.set(message, left);
    }
  }
  return byReport ? { byReport, leftByMessage: leftByMessage ?? new Map() } : NO_REPORT_BLOCKS;
}
