import { api } from '@/api/client';

/** The pack's route, `GET /api/v1/usage` (`packs/usage/routes.py` on the server). */
const BASE = '/api/v1/usage';

/** 0 is all time. */
export type UsageRange = 7 | 30 | 90 | 0;

export interface UsageTotals {
  turns: number;
  cost_usd: number;
  /** Of `cost_usd`, what ran on the person's own provider keys. */
  own_key_cost_usd: number;
  input_tokens: number;
  cached_tokens: number;
  output_tokens: number;
  first_at: string | null;
}

export interface UsageDay {
  /** `YYYY-MM-DD` in the person's own timezone. */
  day: string;
  turns: number;
  cost_usd: number;
}

export interface UsageModel {
  model: string;
  cost_usd: number;
  calls: number;
  input_tokens: number;
  cached_tokens: number;
  output_tokens: number;
}

export interface UsageWorkspace {
  workspace_id: string | null;
  name: string | null;
  deleted: boolean;
  turns: number;
  cost_usd: number;
}

export interface UsageService {
  service: string;
  count: number;
}

export interface Usage {
  days: UsageRange;
  timezone: string;
  totals: UsageTotals;
  daily: UsageDay[];
  models: UsageModel[];
  workspaces: UsageWorkspace[];
  services: UsageService[];
}

export async function getUsage(days: UsageRange): Promise<Usage> {
  const { data } = await api.get<Usage>(BASE, { params: { days } });
  return data;
}
