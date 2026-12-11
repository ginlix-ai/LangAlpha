import { describe, it, expect, vi } from 'vitest';
import { renderHook, act } from '@testing-library/react';
import React, { type ReactNode } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '../../lib/queryKeys';
import {
  useAnswerSecretRequest,
  useCreateUserVaultSecret,
  useImportUserVaultSecrets,
  usePreviewUserVaultImport,
  useUpdateUserVaultSecret,
  useDeleteUserVaultSecret,
} from '../useUserVault';

vi.mock('../../pages/ChatAgent/utils/api', () => ({
  getUserVaultSecrets: vi.fn(),
  createUserVaultSecret: vi.fn().mockResolvedValue({}),
  updateUserVaultSecret: vi.fn().mockResolvedValue({}),
  deleteUserVaultSecret: vi.fn().mockResolvedValue({}),
  previewUserVaultImport: vi.fn().mockResolvedValue({ secrets: [], skipped: [], remaining_slots: 1 }),
  importUserVaultSecrets: vi.fn().mockResolvedValue({ created: [], replaced: [], skipped: [] }),
}));
vi.mock('@/api/cliApprovals', () => ({ submitCliApprovalSecret: vi.fn().mockResolvedValue(undefined) }));

const SECRET = 'sk-v4lue-n3ver-cached';

/**
 * Runs one mutation with the vault and MCP reads in the cache, and reports
 * what it invalidated and everything the client kept afterwards, with the
 * hook still mounted, as a page that saved a key stays mounted.
 */
async function run<T>(hookFn: () => T, fire: (mutation: T) => Promise<unknown>) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  for (const key of [queryKeys.userVault.secrets(), queryKeys.mcp.all]) client.setQueryData(key, {});
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  const { result } = renderHook(hookFn, { wrapper });
  await act(async () => {
    await fire(result.current);
  });
  return {
    invalidated: (key: readonly unknown[]) => client.getQueryState(key)?.isInvalidated,
    kept: JSON.stringify([
      client.getQueryCache().getAll().map((q) => [q.queryKey, q.state]),
      client.getMutationCache().getAll().map((m) => m.state),
    ]),
  };
}

/**
 * needs_secret on server rows derives from vault state, and a settled MCP
 * query stops polling — so every vault mutation must invalidate the MCP keys
 * or the "needs secret" pill outlives the fix that clears it.
 */
describe('vault mutations refresh catalog and workspace MCP lists', () => {
  // Account secrets feed needs_secret on the catalog AND on every workspace
  // list, so the whole mcp prefix goes.
  it.each<[string, () => ReturnType<typeof run>]>([
    ['create', () => run(() => useCreateUserVaultSecret(), (m) => m.mutateAsync({ name: 'K', value: SECRET }))],
    ['update', () => run(() => useUpdateUserVaultSecret(), (m) => m.mutateAsync({ name: 'K', body: { value: SECRET } }))],
    ['delete', () => run(() => useDeleteUserVaultSecret(), (m) => m.mutateAsync('K'))],
    ['import', () => run(() => useImportUserVaultSecrets(), (m) => m.mutateAsync({ content: `K=${SECRET}`, only: ['K'], replacing: [] }))],
    ['a secret request answered', () => run(() => useAnswerSecretRequest(), (m) => m.mutateAsync({ approvalId: 'ap-1', value: SECRET, replacing: false }))],
  ])('%s invalidates the vault and the mcp prefix', async (_name, go) => {
    const { invalidated } = await go();
    expect(invalidated(queryKeys.userVault.secrets())).toBe(true);
    expect(invalidated(queryKeys.mcp.all)).toBe(true);
  });

  // Probe verdicts ride under that prefix: they are cached with staleTime:
  // Infinity, so `missing_secrets` would outlive the secret that answers it.
  it('covers probe verdicts through the prefix', () => {
    expect(queryKeys.mcp.probes().slice(0, queryKeys.mcp.all.length)).toEqual(queryKeys.mcp.all);
  });
});

describe('a secret value never sits in the cache', () => {
  it.each<[string, () => ReturnType<typeof run>]>([
    ['create', () => run(() => useCreateUserVaultSecret(), (m) => m.mutateAsync({ name: 'K', value: SECRET }))],
    ['update', () => run(() => useUpdateUserVaultSecret(), (m) => m.mutateAsync({ name: 'K', body: { value: SECRET } }))],
    ['preview', () => run(() => usePreviewUserVaultImport(), (m) => m.mutateAsync(`K=${SECRET}`))],
    ['import', () => run(() => useImportUserVaultSecrets(), (m) => m.mutateAsync({ content: `K=${SECRET}`, only: ['K'], replacing: [] }))],
    ['a secret request answered', () => run(() => useAnswerSecretRequest(), (m) => m.mutateAsync({ approvalId: 'ap-1', value: SECRET, replacing: false }))],
  ])('%s', async (_name, go) => {
    const { kept } = await go();
    expect(kept).not.toContain(SECRET);
  });
});

describe('a settled secret write reaches its arguments no more', () => {
  // The cache holds the call's thunk, which JSON hides; a thunk still closing
  // over the `.env` text would keep it in memory as long as the hook is mounted.
  it('the thunk the cache keeps sends nothing again', async () => {
    const api = await import('../../pages/ChatAgent/utils/api');
    const preview = vi.mocked(api.previewUserVaultImport);
    preview.mockClear();
    const client = new QueryClient();
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => usePreviewUserVaultImport(), { wrapper });
    await act(async () => {
      await result.current.mutateAsync(`K=${SECRET}`);
    });

    const [kept] = client.getMutationCache().getAll();
    const thunk = kept!.state.variables as () => Promise<unknown>;
    await expect(thunk()).rejects.toThrow('A secret write is sent once');
    expect(preview).toHaveBeenCalledTimes(1);
    expect(preview).toHaveBeenCalledWith(`K=${SECRET}`);
  });
});
