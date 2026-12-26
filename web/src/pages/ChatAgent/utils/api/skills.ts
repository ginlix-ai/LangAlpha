/**
 * Skills API — the merged platform + user + workspace tiers.
 *
 * The default (enabled-only) list feeds the slash-command menu; the
 * management view passes `includeDisabled` to also render disabled rows.
 * A `workspaceId` selects the workspace-effective view (workspace rows
 * shadow same-named user skills there); the workspace CRUD lives under
 * /api/v1/workspaces/{id}/skills, mirroring workspace MCP servers.
 */
import { api } from '@/api/client';

export interface SkillInfo {
  name: string;
  description: string;
  tool_count: number;
  tools: string[];
  command: string | null;
  /** `org`: delivered from the organization catalog; read-only here but for the per-workspace switch. */
  origin: 'platform' | 'user' | 'workspace' | 'org';
  enabled: boolean;
  editable: boolean;
  deletable: boolean;
  confirmed: boolean;
  plugin_id: string | null;
  /** Set when the skill was installed by an Agent Plugins package. */
  plugin_name?: string | null;
  /** The owning plugin's enabled state; false = suppressed everywhere. */
  plugin_enabled?: boolean | null;
  size_bytes: number;
  updated_at: string | null;
  disabled_scope: 'user' | 'workspace' | null;
  shadows_inherited: boolean;
  /** The scope a workspace-tier row belongs to (null = user/platform tier). */
  workspace_id?: string | null;
  /** Workspaces where an all-workspaces skill is switched off (deny-list);
   * populated in the all-scopes view only. */
  disabled_workspace_ids?: string[];
  /** Whether a workspace created later starts with it on; all-scopes view
   * only, and absent from a server that cannot set it. */
  enabled_in_new_workspaces?: boolean;
  /** An `org` row's catalog item and the version delivered. */
  catalog_item_id?: string | null;
  catalog_version?: number | null;
  /** The version delivered is the item's draft, which reaches its maintainers alone. */
  catalog_draft?: boolean;
  /** An own skill whose name a delivered catalog skill takes, so the agent gets that one instead. */
  shadowed_by_org?: boolean;
}

function uploadConfig(onProgress: ((percent: number) => void) | null) {
  return {
    onUploadProgress: onProgress
      ? (e: { loaded: number; total?: number }) => {
          if (e.total) onProgress(Math.round((e.loaded / e.total) * 100));
        }
      : undefined,
  };
}

export async function getSkills(opts?: {
  includeDisabled?: boolean;
  workspaceId?: string | null;
  allScopes?: boolean;
}): Promise<SkillInfo[]> {
  const params: Record<string, string | boolean> = {};
  if (opts?.includeDisabled) params.include_disabled = true;
  if (opts?.workspaceId) params.workspace_id = opts.workspaceId;
  if (opts?.allScopes) params.all_scopes = true;
  const { data } = await api.get('/api/v1/skills', { params });
  return data.skills || [];
}

/** What one upload may hold on this server. `max_upload_bytes` weighs the
 * zip as sent; `max_stored_bytes` the skill as kept, re-zipped after what an
 * upload sets aside, and is null where the deployment has no such cap. */
export interface SkillLimits {
  max_upload_bytes: number;
  max_stored_bytes: number | null;
  max_files: number;
  max_file_bytes: number;
  max_unpacked_bytes: number;
  max_skill_md_bytes: number;
}

export async function getSkillLimits(): Promise<SkillLimits> {
  const { data } = await api.get<SkillLimits>('/api/v1/skills/limits');
  return data;
}

/** Re-scope a skill row: user tier (every workspace) ↔ one workspace. Both
 * scopes are explicit because names are only unique within one scope. */
export async function moveSkill(
  name: string,
  fromWorkspaceId: string | null,
  toWorkspaceId: string | null,
): Promise<SkillInfo> {
  const { data } = await api.post<SkillInfo>(
    `/api/v1/skills/${encodeURIComponent(name)}/move`,
    { from_workspace_id: fromWorkspaceId, to_workspace_id: toWorkspaceId },
  );
  return data;
}

export async function uploadSkill(
  file: File,
  onProgress: ((percent: number) => void) | null = null,
): Promise<SkillInfo> {
  const formData = new FormData();
  formData.append('file', file);
  const { data } = await api.post<SkillInfo>(
    '/api/v1/skills',
    formData,
    uploadConfig(onProgress),
  );
  return data;
}

/** Toggles either tier by name: user rows flip in place, builtin names write
 * the per-user disable. */
export async function setSkillEnabled(name: string, enabled: boolean): Promise<SkillInfo> {
  const { data } = await api.patch<SkillInfo>(
    `/api/v1/skills/${encodeURIComponent(name)}`,
    { enabled },
  );
  return data;
}

/** What a workspace created later starts with; touches no existing one. */
export async function setSkillNewWorkspaces(name: string, enabled: boolean) {
  const { data } = await api.patch(
    `/api/v1/skills/${encodeURIComponent(name)}/new-workspaces`,
    { enabled },
  );
  return data;
}

/** Re-alias a skill's slash trigger; null clears back to the name. Same
 * tier dispatch as the enabled toggle (builtin names write a preference). */
export async function setSkillCommand(
  name: string,
  command: string | null,
): Promise<SkillInfo> {
  const { data } = await api.patch<SkillInfo>(
    `/api/v1/skills/${encodeURIComponent(name)}`,
    { command },
  );
  return data;
}

export async function deleteSkill(name: string): Promise<void> {
  await api.delete(`/api/v1/skills/${encodeURIComponent(name)}`);
}

export interface SkillFile {
  /** Relative to the skill's folder: `SKILL.md`, `references/sector-drivers.md`. */
  path: string;
  size: number;
}

export interface SkillContent {
  name: string;
  path: string;
  /** Null when the file is not text, or too large to show. */
  content: string | null;
  size: number;
  /** Every file in the skill's folder. */
  files: SkillFile[];
}

/** One file of a skill (SKILL.md by default) with its folder's listing.
 *  `scope` is the copy: `'org'` the organization's that reaches the viewer,
 *  a workspace id that workspace's, null the account's, most specific tier
 *  first (user → platform). */
export async function getSkillContent(
  name: string,
  scope: 'org' | (string & {}) | null = null,
  path = 'SKILL.md',
): Promise<SkillContent> {
  const where = scope === 'org' ? { origin: 'org' } : scope ? { workspace_id: scope } : {};
  const { data } = await api.get(`/api/v1/skills/${encodeURIComponent(name)}/content`, {
    params: { ...where, path },
  });
  return data;
}

export async function uploadWorkspaceSkill(
  workspaceId: string,
  file: File,
  onProgress: ((percent: number) => void) | null = null,
): Promise<SkillInfo> {
  const formData = new FormData();
  formData.append('file', file);
  const { data } = await api.post<SkillInfo>(
    `/api/v1/workspaces/${workspaceId}/skills`,
    formData,
    uploadConfig(onProgress),
  );
  return data;
}

/** Workspace rows flip in place; inherited names (platform or user tier)
 * write a workspace-level disable. */
export async function setWorkspaceSkillEnabled(
  workspaceId: string,
  name: string,
  enabled: boolean,
): Promise<SkillInfo> {
  const { data } = await api.patch<SkillInfo>(
    `/api/v1/workspaces/${workspaceId}/skills/${encodeURIComponent(name)}`,
    { enabled },
  );
  return data;
}

/** Re-alias a workspace-scoped row's trigger; inherited names 409. */
export async function setWorkspaceSkillCommand(
  workspaceId: string,
  name: string,
  command: string | null,
): Promise<SkillInfo> {
  const { data } = await api.patch<SkillInfo>(
    `/api/v1/workspaces/${workspaceId}/skills/${encodeURIComponent(name)}`,
    { command },
  );
  return data;
}

export async function deleteWorkspaceSkill(
  workspaceId: string,
  name: string,
): Promise<void> {
  await api.delete(
    `/api/v1/workspaces/${workspaceId}/skills/${encodeURIComponent(name)}`,
  );
}
