/**
 * Feature-flag endpoints.
 * `getFeatures` returns the whole envelope: the effective per-user flag list
 * and, from a server new enough to say, the packs it runs. `setFeatureOverride`
 * writes (or clears with null) a user override and returns the full refreshed
 * flag list.
 */
import { api } from '@/api/client';
import type { FeatureState } from '@/types/api';

export interface FeaturesResponse {
  features: FeatureState[];
  /** The packs the server runs, in its order; absent from a server older than the field. */
  packs?: string[];
}

export async function getFeatures(): Promise<FeaturesResponse> {
  const { data } = await api.get<FeaturesResponse>('/api/v1/features');
  return data;
}

export async function setFeatureOverride(key: string, enabled: boolean | null): Promise<FeatureState[]> {
  const { data } = await api.put<{ features: FeatureState[] }>(`/api/v1/features/${encodeURIComponent(key)}`, { enabled });
  return data.features;
}
