/**
 * The usage panel's figures, read off the server's answer once so the panel
 * only lays them out.
 */
import { hitRate } from '../session/tokenUsage';
import type { ThreadUsage, ThreadUsageModel, UsageBillingType } from './api';

/** The models one payer paid for, with their totals. */
export interface PayerGroup {
  billing: UsageBillingType;
  models: ThreadUsageModel[];
  tokens: number;
  /** At each model's list price: what the user's provider billed, roughly. */
  listValueUsd: number;
}

export type ToolKind = 'search' | 'pages' | 'images' | 'research' | 'other';

/** A vendor account of the deployment's that the agent's code made paid calls on. */
export interface VendorShare {
  vendor: string;
  label: string;
  credits: number;
  calls: number;
  tools: { tool: string; count: number }[];
}

/** What the deployment paid for, by part. */
export interface DeploymentShare {
  credits: number;
  models: { credits: number; tokens: number };
  tools: { credits: number; calls: number; kinds: [ToolKind, number][] };
  vendors: VendorShare[];
  /** Tools or data calls were charged beside the models, so the total reads
   *  as its parts. Web search and the vendors run on the deployment's keys
   *  whichever model a turn used. */
  split: boolean;
}

export interface ThreadUsageSummary {
  /** The share of the input read from cache; null with no input. */
  hit: number | null;
  /** The payers of model calls, the deployment first, each with a model. */
  payers: PayerGroup[];
  /** Null when the deployment paid for nothing. */
  deployment: DeploymentShare | null;
  /** The user's own keys and plans that served calls. Nothing was charged for
   *  them here, so they are priced as an estimate. */
  ownPaid: PayerGroup[];
  /** Other members' calls in a shared thread, by tokens alone. */
  others: PayerGroup | null;
}

const PAYER_ORDER: readonly UsageBillingType[] = ['platform', 'byok', 'oauth', 'member'];

const sum = <T>(rows: readonly T[], of: (row: T) => number) => rows.reduce((n, row) => n + of(row), 0);

export function summarizeThreadUsage(usage: ThreadUsage): ThreadUsageSummary {
  const { tokens } = usage;
  const payers = PAYER_ORDER
    .map((billing): PayerGroup => {
      const models = usage.models.filter((m) => m.billing_type === billing);
      return { billing, models, tokens: sum(models, (m) => m.tokens), listValueUsd: sum(models, (m) => m.list_value_usd) };
    })
    .filter((p) => p.models.length > 0);

  const platformTokens = payers.find((p) => p.billing === 'platform')?.tokens ?? 0;
  const vendors = usage.data_calls
    .filter((v) => v.charged_credits > 0)
    .map((v): VendorShare => ({
      vendor: v.vendor,
      label: v.label,
      credits: v.charged_credits,
      calls: sum(v.calls, (c) => c.count),
      tools: v.calls,
    }));
  const tools = {
    credits: usage.tools.charged_credits,
    calls: sum(usage.tools.services, (s) => s.count),
    kinds: toolKinds(usage.tools.services),
  };

  return {
    hit: hitRate(tokens.cached, tokens.cached + tokens.cache_write + tokens.input),
    payers,
    deployment: platformTokens > 0 || usage.charged_credits > 0
      ? {
        credits: usage.charged_credits,
        models: { credits: usage.model_credits, tokens: platformTokens },
        tools,
        vendors,
        split: tools.credits > 0 || vendors.length > 0,
      }
      : null,
    ownPaid: payers.filter((p) => (p.billing === 'byok' || p.billing === 'oauth') && p.tokens > 0),
    others: payers.find((p) => p.billing === 'member' && p.tokens > 0) ?? null,
  };
}

/** Calls by what they did, from the service names the server records
 *  (`<provider>_<capability>`), most first; the provider is left out. */
function toolKinds(services: ThreadUsage['tools']['services']): [ToolKind, number][] {
  const kindOf = (name: string): ToolKind => {
    if (name.endsWith('_images')) return 'images';
    if (name.endsWith('_search')) return 'search';
    if (/_(fetch|crawl|map)$/.test(name)) return 'pages';
    if (name.endsWith('_research')) return 'research';
    return 'other';
  };
  const counts = new Map<ToolKind, number>();
  for (const s of services) counts.set(kindOf(s.name), (counts.get(kindOf(s.name)) ?? 0) + s.count);
  return [...counts].filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]);
}
