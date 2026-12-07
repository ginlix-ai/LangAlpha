import { describe, it, expect, vi, beforeEach } from 'vitest';
import { waitFor } from '@testing-library/react';
import { QueryClient } from '@tanstack/react-query';
import { renderHookWithProviders } from '@/test/utils';
import type { FeatureState } from '@/types/api';
import type { FeaturesResponse } from '@/api/features';

vi.mock('@/api/features', () => ({
  getFeatures: vi.fn(),
  setFeatureOverride: vi.fn(),
}));

import { getFeatures, setFeatureOverride } from '@/api/features';
import { queryKeys } from '@/lib/queryKeys';
import { useFeatures, useFeatureEnabled, useSetFeatureOverride } from '../useFeatures';

const mockGetFeatures = getFeatures as unknown as ReturnType<typeof vi.fn>;
const mockSetFeatureOverride = setFeatureOverride as unknown as ReturnType<typeof vi.fn>;

function feature(overrides: Partial<FeatureState> & { key: string }): FeatureState {
  return {
    label: overrides.key,
    description: '',
    enabled: false,
    gate: 'opt_out',
    min_tier: null,
    user_override: null,
    ...overrides,
  };
}

const FEATURES: FeatureState[] = [
  feature({ key: 'market_watch', label: 'Market watch', enabled: true }),
  feature({ key: 'beta_thing', label: 'Beta thing', enabled: false }),
];

function freshQueryClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity }, mutations: { retry: false } },
  });
}

describe('useFeatures', () => {
  beforeEach(() => {
    mockGetFeatures.mockReset();
    mockSetFeatureOverride.mockReset();
  });

  it('returns the feature list via getFeatures()', async () => {
    mockGetFeatures.mockResolvedValue({ features: FEATURES });
    const { result } = renderHookWithProviders(() => useFeatures());
    await waitFor(() => expect(result.current.data).toBeDefined());
    expect(result.current.data).toEqual(FEATURES);
  });
});

describe('useFeatureEnabled', () => {
  beforeEach(() => {
    mockGetFeatures.mockReset();
  });

  it('returns true for an enabled flag', async () => {
    mockGetFeatures.mockResolvedValue({ features: FEATURES });
    const { result } = renderHookWithProviders(() => useFeatureEnabled('market_watch'));
    await waitFor(() => expect(result.current).toBe(true));
  });

  it('returns false for a disabled flag', async () => {
    mockGetFeatures.mockResolvedValue({ features: FEATURES });
    // Both hooks share one render (one query client): the wait settles the
    // SAME query the gate reads, so this asserts "disabled", not "loading".
    const { result } = renderHookWithProviders(() => ({
      enabled: useFeatureEnabled('beta_thing'),
      features: useFeatures(),
    }));
    await waitFor(() => expect(result.current.features.data).toBeDefined());
    expect(result.current.enabled).toBe(false);
  });

  it('returns false while loading (fails closed)', () => {
    // Never-resolving fetch keeps the query pending; the gate must read false.
    mockGetFeatures.mockReturnValue(new Promise<FeaturesResponse>(() => {}));
    const { result } = renderHookWithProviders(() => useFeatureEnabled('market_watch'));
    expect(result.current).toBe(false);
  });

  it('returns false for an unknown flag', async () => {
    mockGetFeatures.mockResolvedValue({ features: FEATURES });
    const { result } = renderHookWithProviders(() => ({
      enabled: useFeatureEnabled('does_not_exist'),
      features: useFeatures(),
    }));
    await waitFor(() => expect(result.current.features.data).toBeDefined());
    expect(result.current.enabled).toBe(false);
  });
});

describe('useSetFeatureOverride', () => {
  beforeEach(() => {
    mockGetFeatures.mockReset();
    mockSetFeatureOverride.mockReset();
  });

  it('updates the features cache from the mutation response', async () => {
    const queryClient = freshQueryClient();
    mockGetFeatures.mockResolvedValue({ features: FEATURES });
    const updated: FeatureState[] = [
      feature({ key: 'market_watch', label: 'Market watch', enabled: false, user_override: false }),
      FEATURES[1],
    ];
    mockSetFeatureOverride.mockResolvedValue(updated);

    const { result } = renderHookWithProviders(
      () => ({ features: useFeatures(), setOverride: useSetFeatureOverride() }),
      { queryClient },
    );
    await waitFor(() => expect(result.current.features.data).toEqual(FEATURES));

    await result.current.setOverride.mutateAsync({ key: 'market_watch', enabled: false });

    expect(mockSetFeatureOverride).toHaveBeenCalledWith('market_watch', false);
    // setQueryData in onSuccess propagates the returned list without a refetch.
    await waitFor(() => expect(result.current.features.data).toEqual(updated));
    expect(mockGetFeatures).toHaveBeenCalledTimes(1);
  });

  it('keeps the packs the read carried when an override lands', async () => {
    const queryClient = freshQueryClient();
    mockGetFeatures.mockResolvedValue({ features: FEATURES, packs: [] });
    mockSetFeatureOverride.mockResolvedValue(FEATURES);
    const { result } = renderHookWithProviders(
      () => ({ features: useFeatures(), setOverride: useSetFeatureOverride() }),
      { queryClient },
    );
    await waitFor(() => expect(result.current.features.data).toEqual(FEATURES));
    await result.current.setOverride.mutateAsync({ key: 'market_watch', enabled: false });
    expect(queryClient.getQueryData(queryKeys.features.list())).toEqual({ features: FEATURES, packs: [] });
  });

  it('marks what is read under the toggled flag stale, and only that', async () => {
    const queryClient = freshQueryClient();
    queryClient.setQueryData(['features', 'market_watch', 'status'], { ok: true });
    queryClient.setQueryData(['features', 'beta_thing', 'status'], { ok: true });
    mockSetFeatureOverride.mockResolvedValue(FEATURES);

    const { result } = renderHookWithProviders(() => useSetFeatureOverride(), { queryClient });
    await result.current.mutateAsync({ key: 'market_watch', enabled: false });

    expect(queryClient.getQueryState(['features', 'market_watch', 'status'])?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(['features', 'beta_thing', 'status'])?.isInvalidated).toBe(false);
  });

  it('reads the Claude Code choice again once Claude Code is toggled, which may drop a stored token', async () => {
    const queryClient = freshQueryClient();
    queryClient.setQueryData(queryKeys.user.claudeCodeCustody(), { mode: 'stored' });
    mockSetFeatureOverride.mockResolvedValue(FEATURES);

    const { result } = renderHookWithProviders(() => useSetFeatureOverride(), { queryClient });
    await result.current.mutateAsync({ key: 'market_watch', enabled: false });
    expect(queryClient.getQueryState(queryKeys.user.claudeCodeCustody())?.isInvalidated).toBe(false);
    await result.current.mutateAsync({ key: 'claude_code_runtime', enabled: false });
    expect(queryClient.getQueryState(queryKeys.user.claudeCodeCustody())?.isInvalidated).toBe(true);
  });
  it('reads the Claude Code status again where turning it off was refused after the token went', async () => {
    const queryClient = freshQueryClient();
    queryClient.setQueryData(queryKeys.features.claudeCodeStatus(), { state: 'signed_in' });
    mockSetFeatureOverride.mockRejectedValue(new Error('500'));

    const { result } = renderHookWithProviders(() => useSetFeatureOverride(), { queryClient });
    await result.current.mutateAsync({ key: 'claude_code_runtime', enabled: false }).catch(() => {});
    await waitFor(() => expect(queryClient.getQueryState(queryKeys.features.claudeCodeStatus())?.isInvalidated).toBe(true));
  });
});
