import { useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { apiErrorStatus } from '@/api/errors';
import { submitCliApprovalSecret } from '@/api/cliApprovals';
import type { SecretImportPreview, SecretImportResult } from '@/api/vaultImport';
import { queryKeys } from '../lib/queryKeys';
import { invalidateVaultFanout } from './mcpFanout';
import {
  createUserVaultSecret,
  deleteUserVaultSecret,
  getUserVaultBlueprints,
  getUserVaultSecrets,
  importUserVaultSecrets,
  previewUserVaultImport,
  updateUserVaultSecret,
} from '../pages/ChatAgent/utils/api';

/** React Query hooks for the user-level vault (Plugins → Secrets). */

export function useUserVaultSecrets(enabled = true) {
  return useQuery({
    queryKey: queryKeys.userVault.secrets(),
    queryFn: getUserVaultSecrets,
    enabled,
    staleTime: 30_000,
  });
}

/** Credentials builtin servers and enabled plugins declare but the vault
 * doesn't hold yet; any secret/plugin mutation invalidates it by prefix. */
export function useUserVaultBlueprints(enabled = true) {
  return useQuery({
    queryKey: queryKeys.userVault.blueprints(),
    queryFn: getUserVaultBlueprints,
    enabled,
    staleTime: 30_000,
  });
}

/**
 * A 404 or 409 means the list the user acted on is out of date (the key was
 * added or deleted from another tab, or the account filled up there), so the
 * list is read again and the form can point at what is really there.
 */
function refreshIfStale(queryClient: QueryClient, err: unknown) {
  const status = apiErrorStatus(err);
  if (status === 404 || status === 409) {
    queryClient.invalidateQueries({ queryKey: queryKeys.userVault.all });
  }
}

/**
 * A mutation whose arguments hold a secret value or a `.env` text, which must
 * never sit in the mutation cache. React Query keeps a mounted hook's latest
 * mutation there, variables included, for as long as the hook stays mounted
 * (`gcTime` only times the collection after it unmounts), and devtools show
 * them. So each call goes in as a thunk, and the thunk reaches its arguments
 * through a holder it empties once sent: the cache holds a function, and
 * after the call, a function that reaches nothing. Callers still pass their
 * arguments to `mutateAsync`.
 */
function useSecretMutation<V, R>(
  send: (vars: V) => Promise<R>,
  on: { onSuccess?: (result: R) => void; onError?: (err: Error) => void } = {},
) {
  const { mutateAsync, isPending, error, reset } = useMutation({
    mutationFn: (call: () => Promise<R>) => call(),
    // Each call's arguments are gone once sent, so a retry has nothing to send.
    retry: false,
    onSuccess: on.onSuccess,
    onError: on.onError,
  });
  const call = (vars: V) => {
    let held: { vars: V } | undefined = { vars };
    return mutateAsync(() => {
      if (held === undefined) return Promise.reject(new Error('A secret write is sent once'));
      const { vars: sent } = held;
      held = undefined;
      return send(sent);
    });
  };
  return { mutateAsync: call, isPending, error, reset };
}

/** A vault write: on success the vault and the MCP rows it answers are read again; refused, a stale list is. */
function useVaultWrite<V, R>(send: (vars: V) => Promise<R>) {
  const queryClient = useQueryClient();
  return useSecretMutation(send, {
    onSuccess: () => invalidateVaultFanout(queryClient),
    onError: (err) => refreshIfStale(queryClient, err),
  });
}

export function useCreateUserVaultSecret() {
  return useVaultWrite((body: { name: string; value: string; description?: string }) => createUserVaultSecret(body));
}

export function useUpdateUserVaultSecret() {
  return useVaultWrite(({ name, body }: { name: string; body: { value?: string; description?: string } }) =>
    updateUserVaultSecret(name, body),
  );
}

export function useDeleteUserVaultSecret() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => deleteUserVaultSecret(name),
    onSuccess: () => invalidateVaultFanout(queryClient),
    onError: (err) => refreshIfStale(queryClient, err),
  });
}

/** What a `.env` text would write, without writing it. */
export function usePreviewUserVaultImport() {
  return useSecretMutation((content: string): Promise<SecretImportPreview> => previewUserVaultImport(content));
}

/** Writes the keys of a `.env` text named in `only`, replacing only the saved ones in `replacing`. */
export function useImportUserVaultSecrets() {
  return useVaultWrite(
    ({ content, only, replacing }: { content: string; only: string[]; replacing: string[] }): Promise<SecretImportResult> =>
      importUserVaultSecrets(content, only, replacing),
  );
}

/**
 * Answers an agent's secret request with its value, which the server saves to
 * the vault; `replacing` is whether the dialog said it replaces a saved one.
 * Whether the agent was told, and a refusal that the request no longer waits
 * (`answeredElsewhere`), are the caller's to read.
 */
export function useAnswerSecretRequest() {
  return useVaultWrite(({ approvalId, value, replacing }: { approvalId: string; value: string; replacing: boolean }) =>
    submitCliApprovalSecret(approvalId, value, replacing),
  );
}
