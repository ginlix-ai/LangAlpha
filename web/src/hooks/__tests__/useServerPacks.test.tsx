import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook, waitFor } from '@testing-library/react';
import { QueryClient } from '@tanstack/react-query';
import { renderHookWithProviders } from '@/test/utils';
import { BUILD_PACKS, type OfferedPacks } from '@/packs/offered';
import type { FeaturesResponse } from '@/api/features';

vi.mock('@/api/features', () => ({
  getFeatures: vi.fn(),
  setFeatureOverride: vi.fn(),
}));

import { getFeatures } from '@/api/features';
import { useFeatures } from '../useFeatures';
import { useServerPacks } from '../useServerPacks';

const mockGetFeatures = getFeatures as unknown as ReturnType<typeof vi.fn>;

function client() {
  return new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
}

/** The answer once the shell's own features read has settled, as the app reads it. */
async function answered(response: FeaturesResponse | Error): Promise<{ current: { packs: OfferedPacks; settled: boolean } }> {
  mockGetFeatures.mockImplementation(() => (response instanceof Error ? Promise.reject(response) : Promise.resolve(response)));
  const { result } = renderHookWithProviders(
    () => {
      const read = useFeatures();
      return { packs: useServerPacks(), settled: read.isSuccess || read.isError };
    },
    { queryClient: client() },
  );
  await waitFor(() => expect(result.current.settled).toBe(true));
  return result;
}

describe('useServerPacks', () => {
  beforeEach(() => {
    mockGetFeatures.mockReset();
  });

  it('offers the build’s packs while the features read is pending', async () => {
    let answer: (response: FeaturesResponse) => void = () => {};
    mockGetFeatures.mockImplementation(() => new Promise<FeaturesResponse>((resolve) => (answer = resolve)));
    const { result } = renderHookWithProviders(() => ({ read: useFeatures(), packs: useServerPacks() }), { queryClient: client() });
    expect(result.current.read.isPending).toBe(true);
    expect(result.current.packs).toBe(BUILD_PACKS);
    expect(result.current.packs.has('finance')).toBe(true);
    answer({ features: [], packs: [] });
    await waitFor(() => expect(result.current.packs.has('finance')).toBe(false));
  });

  it('offers the build’s packs when the read failed', async () => {
    const result = await answered(new Error('offline'));
    expect(result.current.packs).toBe(BUILD_PACKS);
  });

  it('offers the build’s packs to a server older than the field', async () => {
    const result = await answered({ features: [] });
    expect(result.current.packs).toBe(BUILD_PACKS);
  });

  it('offers no pack where the server runs none', async () => {
    const result = await answered({ features: [], packs: [] });
    expect(result.current.packs.has('finance')).toBe(false);
  });

  it('offers finance where the server runs it', async () => {
    const result = await answered({ features: [], packs: ['finance'] });
    expect(result.current.packs).toBe(BUILD_PACKS);
    expect(result.current.packs.has('finance')).toBe(true);
  });

  it('offers what the build carries where the server also runs a pack the build lacks', async () => {
    const result = await answered({ features: [], packs: ['crm', 'finance'] });
    expect(result.current.packs).toBe(BUILD_PACKS);
    expect(result.current.packs.has('finance')).toBe(true);
  });

  it('keeps one answer for one server list, so a table built for it is built once', async () => {
    const first = await answered({ features: [], packs: [] });
    const second = await answered({ features: [], packs: [] });
    expect(second.current.packs).toBe(first.current.packs);
  });

  it('offers the build’s packs outside any query client, as on a page with no features read', () => {
    const { result } = renderHook(() => useServerPacks());
    expect(result.current).toBe(BUILD_PACKS);
  });

  it('never asks for the features itself', () => {
    renderHookWithProviders(() => useServerPacks(), { queryClient: client() });
    expect(mockGetFeatures).not.toHaveBeenCalled();
  });
});
