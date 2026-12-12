/**
 * Feature-flag endpoints.
 * `getFeatures` returns the whole envelope: the effective per-user flag list
 * and, from a server new enough to say, the packs it runs and the product it
 * is. `setFeatureOverride`
 * writes (or clears with null) a user override and returns the full refreshed
 * flag list.
 */
import { api, ApiError } from '@/api/client';
import type { FeatureState } from '@/types/api';

/** The product's pages; null where it has none. */
export interface ProductLinks {
  docs: string | null;
  download: string | null;
}

/** The product the server is, from its config: the name people read and its pages. */
export interface ProductInfo {
  name: string;
  links: ProductLinks;
  /** The app's path to open on; null leaves it to the packs. The app opens where its build's copy, `VITE_OPENING`, says. */
  opening: string | null;
}

export interface FeaturesResponse {
  features: FeatureState[];
  /** The packs the server runs, in its order; absent from a server older than the field. */
  packs?: string[];
  /** Absent from a server older than the field. */
  product?: ProductInfo;
}

export async function getFeatures(): Promise<FeaturesResponse> {
  const { data } = await api.get<FeaturesResponse>('/api/v1/features');
  return data;
}

/** The packs the server runs, from a read that needs no sign-in. */
export interface PublicPacksResponse {
  packs: string[];
}

/** How long the public read may take, the token lookup before it included, before it fails. */
export const PUBLIC_PACKS_TIMEOUT_MS = 8_000;

/**
 * Absent (404) from a server older than the endpoint. Bounded as a whole, so
 * a hung request fails and its caller's fallback applies.
 */
export async function getPublicPacks(): Promise<PublicPacksResponse> {
  const ctrl = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      ctrl.abort();
      reject(new ApiError(`timeout of ${PUBLIC_PACKS_TIMEOUT_MS}ms exceeded`, 'ECONNABORTED'));
    }, PUBLIC_PACKS_TIMEOUT_MS);
  });
  try {
    const { data } = await Promise.race([
      api.get<PublicPacksResponse>('/api/v1/public/packs', { signal: ctrl.signal, timeout: PUBLIC_PACKS_TIMEOUT_MS }),
      deadline,
    ]);
    return data;
  } finally {
    clearTimeout(timer);
  }
}

export async function setFeatureOverride(key: string, enabled: boolean | null): Promise<FeatureState[]> {
  const { data } = await api.put<{ features: FeatureState[] }>(`/api/v1/features/${encodeURIComponent(key)}`, { enabled });
  return data.features;
}
