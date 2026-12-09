/**
 * The account vault (Plugins → Secrets), the only vault: these secrets back
 * the account's MCP servers and are pushed into every workspace's sandbox.
 */
import { api } from '@/api/client';
import type { SecretImportPreview, SecretImportResult } from '@/api/vaultImport';

export interface UserVaultSecret {
  user_vault_secret_id: string;
  name: string;
  description: string;
  masked_value: string;
  created_at: string;
  updated_at: string;
}

export interface UserVaultSecretList {
  secrets: UserVaultSecret[];
  remaining_slots: number;
}

export async function getUserVaultSecrets(): Promise<UserVaultSecretList> {
  const { data } = await api.get<UserVaultSecretList>('/api/v1/mcp/vault/secrets');
  return { secrets: data.secrets ?? [], remaining_slots: data.remaining_slots ?? 0 };
}

/** A user-tier blueprint; plugin-declared entries carry the plugin's name. */
export interface UserVaultBlueprint {
  name: string;
  label: string;
  description: string;
  docs_url: string | null;
  regex: string | null;
  sources: string[];
  plugin_name?: string | null;
}

export interface UserVaultBlueprintsResponse {
  blueprints: UserVaultBlueprint[];
  remaining_slots: number;
}

/** Credentials builtin servers and enabled plugins declare but the user
 * vault doesn't hold yet — the install wizard's bindings data source. */
export async function getUserVaultBlueprints(): Promise<UserVaultBlueprintsResponse> {
  const { data } = await api.get<UserVaultBlueprintsResponse>(
    '/api/v1/mcp/vault/blueprints',
  );
  return { blueprints: data.blueprints ?? [], remaining_slots: data.remaining_slots ?? 0 };
}

export async function createUserVaultSecret(body: {
  name: string;
  value: string;
  description?: string;
}) {
  const { data } = await api.post('/api/v1/mcp/vault/secrets', body);
  return data as { name: string };
}

export async function updateUserVaultSecret(
  name: string,
  body: { value?: string; description?: string },
) {
  const { data } = await api.put(`/api/v1/mcp/vault/secrets/${name}`, body);
  return data as { name: string };
}

export async function revealUserVaultSecret(name: string): Promise<string> {
  const { data } = await api.get<{ value: string }>(
    `/api/v1/mcp/vault/secrets/${name}/reveal`,
  );
  return data.value;
}

export async function deleteUserVaultSecret(name: string) {
  const { data } = await api.delete(`/api/v1/mcp/vault/secrets/${name}`);
  return data as { ok: boolean };
}

/**
 * The most `.env` text one import sends, in UTF-8 bytes. The server counts
 * characters against the same number, so this check is the stricter one.
 */
export const MAX_SECRET_IMPORT_BYTES = 256 * 1024;

/**
 * What importing `content` (a `.env` file's text) would write, without
 * writing it. A 400 `nothing_to_import` means no line holds a key; a 422 that
 * the text is too large or not text.
 */
export async function previewUserVaultImport(content: string): Promise<SecretImportPreview> {
  const { data } = await api.post<SecretImportPreview>('/api/v1/mcp/vault/import', { content, dry_run: true });
  return data;
}

/**
 * Writes the keys in `content` named in `only`, replacing the value of those
 * in `replacing`, the saved ones the preview showed. A 409 `secret_limit`
 * means the new ones would not fit; a 409 `secret_taken` that some were saved
 * since the preview, which this would replace unseen. Either saves nothing.
 */
export async function importUserVaultSecrets(
  content: string,
  only: string[],
  replacing: string[],
): Promise<SecretImportResult> {
  const { data } = await api.post<SecretImportResult>('/api/v1/mcp/vault/import', { content, only, replacing });
  return data;
}
