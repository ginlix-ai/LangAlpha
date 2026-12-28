/**
 * The usage panel's figures, read off the server's answer once so the panel
 * only lays them out.
 */
import { hitRate } from '../session/tokenUsage';
import type { BotUsage, ThreadUsage, ThreadUsageComputer, ThreadUsageModel, ThreadUsageVendor, UsageBillingType, UsageTotals, WebCallKind } from './api';

/** A vendor account of the deployment's that the agent's code made paid calls on. */
export interface VendorShare {
  vendor: string;
  label: string;
  credits: number;
  calls: number;
  /** Its calls by what they were, most first. */
  parts: { name: { tool: string } | { channel: string }; count: number }[];
}

/** A vendor's calls by tool, or by site where it has one: a thread may read a
 *  dozen channels, and which sites it paid to read is what a person can weigh. */
function vendorParts(calls: ThreadUsageVendor['calls']): VendorShare['parts'] {
  const parts = new Map<string, VendorShare['parts'][number]>();
  for (const { tool, site, count } of calls) {
    const name = site ? { channel: site } : { tool };
    const key = JSON.stringify(name);
    parts.set(key, { name, count: (parts.get(key)?.count ?? 0) + count });
  }
  return [...parts.values()].sort((a, b) => b.count - a.count);
}

/** The agent's web calls, which run on the deployment's keys whichever model
 *  a turn used. */
export interface ToolShare {
  credits: number;
  calls: number;
  kinds: [WebCallKind, number][];
}

/** What the user's own accounts served, at list price. It is no part of the
 *  charge and, on a plan's flat fee, nobody's bill, so it is always shown under
 *  whose accounts they are and never as a figure beside the charge. */
export interface OwnUsage {
  kind: 'oauth' | 'byok' | 'mixed';
  valueUsd: number;
}

export interface ThreadUsageSummary {
  /** The share of the input read from cache; null with no input. */
  hit: number | null;
  /** What the deployment served first, then the user's own keys and plans,
   *  then other members' calls; the server's order (most tokens first) within
   *  each. */
  models: ThreadUsageModel[];
  /** What the deployment charged; null when it served nothing. */
  charged: number | null;
  /** What the user's own keys and plans served; null when they served nothing. */
  own: OwnUsage | null;
  /** Null when no web call was made. One the deployment pays nothing for is
   *  listed all the same, at no charge. */
  tools: ToolShare | null;
  vendors: VendorShare[];
  /** Metered computer time by size, most first. */
  computers: ThreadUsageComputer[];
}

/** Paid by the user's own key or plan, so a cost of it is an estimate. */
export const isOwnPaid = (billing: UsageBillingType): billing is 'byok' | 'oauth' => billing === 'byok' || billing === 'oauth';

/** Which of the user's own accounts are among the payers; null when none is. */
export function ownKind(billing: readonly UsageBillingType[]): OwnUsage['kind'] | null {
  const kinds = new Set(billing.filter(isOwnPaid));
  return kinds.size > 1 ? 'mixed' : [...kinds][0] ?? null;
}

const sum = <T>(rows: readonly T[], of: (row: T) => number) => rows.reduce((n, row) => n + of(row), 0);

/** All a bot has used, rather than one thread. */
export const isBotUsage = (usage: ThreadUsage | BotUsage): usage is BotUsage => 'handed_off' in usage;

export function summarizeThreadUsage(usage: UsageTotals): ThreadUsageSummary {
  const { tokens } = usage;
  const own = usage.models.filter((m) => isOwnPaid(m.billing_type));
  const kind = ownKind(own.filter((m) => m.tokens > 0).map((m) => m.billing_type));
  const served = usage.charged_credits > 0
    || usage.models.some((m) => m.billing_type === 'platform' && m.tokens > 0);

  return {
    hit: hitRate(tokens.cached, tokens.cached + tokens.cache_write + tokens.input),
    models: [
      ...usage.models.filter((m) => m.billing_type === 'platform'),
      ...own,
      ...usage.models.filter((m) => m.billing_type !== 'platform' && !isOwnPaid(m.billing_type)),
    ],
    charged: served ? usage.charged_credits : null,
    own: kind && { kind, valueUsd: sum(own, (m) => m.list_value_usd) },
    tools: usage.tools.charged_credits > 0 || usage.tools.services.some((c) => c.count > 0)
      ? {
        credits: usage.tools.charged_credits,
        calls: sum(usage.tools.services, (c) => c.count),
        kinds: toolKinds(usage.tools.services),
      }
      : null,
    vendors: usage.data_calls
      .filter((v) => v.charged_credits > 0)
      .map((v): VendorShare => ({
        vendor: v.vendor,
        label: v.label,
        credits: v.charged_credits,
        calls: sum(v.calls, (c) => c.count),
        parts: vendorParts(v.calls),
      })),
    computers: usage.computers ?? [],
  };
}

/** Calls by what they did, most first. */
function toolKinds(services: UsageTotals['tools']['services']): [WebCallKind, number][] {
  const counts = new Map<WebCallKind, number>();
  for (const { kind, count } of services) counts.set(kind, (counts.get(kind) ?? 0) + count);
  return [...counts].filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]);
}
