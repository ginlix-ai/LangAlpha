/**
 * Actions the agent asked to take from a command on a computer that wait on
 * the user: the server holds each until it is approved, declined or runs out
 * of time. App-wide, since the request can arrive while any page is open.
 *
 * Each action's `target` and `details` are what the server's builder for it
 * writes (`src/server/dependencies/cli_approval/`).
 */
import { api } from '@/api/client';
import { apiErrorObject, apiErrorStatus } from '@/api/errors';
import type { SecretImportCandidate, SecretImportSkipped } from '@/api/vaultImport';
import type { CatalogFileChange } from '@/types/orgCatalog';

/** Where work a request starts would run. In Home no workspace is named. */
export interface CliApprovalPlace {
  workspace_name: string | null;
  computer_name: string | null;
  in_home: boolean;
}

/** A thread's title, which a thread may not have yet. */
interface ThreadTarget {
  id: string;
  name: string | null;
}

type ApprovalRequest =
  | { action: 'thread_delete'; target: ThreadTarget; details: Record<string, never> }
  | { action: 'workspace_delete'; target: { id: string; name: string }; details: { delete_files: boolean } }
  | {
      action: 'workspace_create';
      target: { id: null; name: string };
      details: { description: string | null; computer_id: string | null; computer_name: string | null };
    }
  | { action: 'automation_delete'; target: { id: string; name: string }; details: Record<string, never> }
  | {
      action: 'computer_remove';
      target: { id: string; name: string };
      details: {
        /** Each is set only on an SSH machine, the one place it acts. */
        remove_key: boolean;
        delete_files: boolean;
        /** The workspaces on the computer, deleted with it. */
        delete_workspaces: string[];
        delete_workspace_names: (string | null)[];
      };
    }
  | {
      action: 'thread_send';
      target: ThreadTarget;
      details: CliApprovalPlace & ({ kind: 'send'; message_preview: string | null } | { kind: 'retry'; message_preview: null });
    }
  | {
      action: 'thread_create';
      /** The workspace the thread starts in; its name is the place's. */
      target: { id: string; name: string | null };
      details: CliApprovalPlace & { message_preview: string | null };
    }
  | {
      action: 'automation_change';
      /** No id for an automation still to be created. */
      target: { id: string | null; name: string };
      details: CliApprovalPlace & { kind: 'create' | 'edit' | 'trigger' | 'resume'; automation_name: string; prompt_preview: string | null };
    }
  | {
      /** A value for the user to type into their vault; answered with the value, or declined. */
      action: 'secret_request';
      /** `exists`: the vault holds one by this name, which the value replaces. */
      target: { name: string; exists: boolean };
      details: { description: string; reason: string };
    }
  | { action: 'secret_delete'; target: { name: string }; details: Record<string, never> }
  | {
      /** Keys from a `.env` file on the computer, written to the vault once approved. No value reaches the app. */
      action: 'secret_import';
      /** Sorted by name; `exists`: the import replaces the value saved now. */
      target: { secrets: SecretImportCandidate[] };
      /** `source`: the file's path on the computer. `skipped`: lines left out, and why. */
      details: { source: string; reason: string; skipped: SecretImportSkipped[] };
    }
  | {
      /** A publish to a knowledge base, which every member of its organization or team then reads. */
      action: 'knowledge_publish';
      /** The knowledge base. */
      target: { id: string; name: string; folder: string };
      /** `source`: the Drive path or thread title. `update_of`: set for an update of an entry, titled `update_title`. */
      details: {
        scope: 'org' | 'team';
        source_kind: 'drive' | 'thread';
        source: string | null;
        title: string | null;
        update_of: string | null;
        update_title: string | null;
      };
    }
  | {
      /** An entry taken from a knowledge base; `target` is the entry, `details.name` the base. */
      action: 'knowledge_unpublish';
      target: { id: string; name: string };
      details: { scope: 'org' | 'team'; name: string; folder: string };
    }
  | {
      /** A change to the organization's skill catalog; `target` is the skill, with no id for one still to be published. */
      action: 'catalog_change';
      target: { id: string | null; name: string };
      details: CatalogChange;
    };

/** Who a skill reaches: the whole organization, or the named teams. */
export interface CatalogAudience {
  org: boolean;
  teams: string[];
}

/**
 * What a `catalog_change` asks for, by `kind`. A publish or make-live carries
 * each file it changes against what is live (for a new skill, against nothing).
 */
export interface CatalogChanges {
  /** `audience` is who the version reaches once live; null for a draft or a new skill. */
  publish: {
    new: boolean;
    draft: boolean;
    note: string;
    replaces_draft: number | null;
    audience: CatalogAudience | null;
    diff: CatalogFileChange[];
  };
  live: { version: number; live_now: number | null; rollback: boolean; audience: CatalogAudience; diff: CatalogFileChange[] };
  unpublish: { version: number };
  discard: { version: number };
  maintainer_add: { email: string; person_name: string | null };
  maintainer_remove: { email: string | null; person_name: string | null };
  ask: { org: boolean; teams: string[]; note: string };
  audience: { before: CatalogAudience; after: CatalogAudience };
  dismiss: { requested_by: string | null; note: string };
}

export type CatalogKind = keyof CatalogChanges;

/** One kind of catalog change, `kind` and all. */
export type CatalogChangeOf<K extends CatalogKind> = { kind: K } & CatalogChanges[K];

export type CatalogChange = { [K in CatalogKind]: CatalogChangeOf<K> }[CatalogKind];

export type CliApprovalAction = ApprovalRequest['action'];

export type CliApproval = ApprovalRequest & {
  approval_id: string;
  /** The list holds only requests still waiting. */
  status: 'pending';
  requester: {
    kind: 'chief_of_staff' | 'analyst' | 'command';
    thread_id: string | null;
    thread_title: string | null;
    workspace_id: string | null;
    workspace_name: string | null;
    computer_name: string | null;
  };
  created_at: string;
  expires_at: string;
};

/** The requests still waiting, oldest first. */
export async function getPendingCliApprovals(): Promise<CliApproval[]> {
  const { data } = await api.get<{ approvals: CliApproval[] }>('/api/v1/cli/approvals');
  return data.approvals;
}

/** Answer one. A 409 (`approval_decided`) or a 404 means it was answered elsewhere or ran out. */
export async function decideCliApproval(approvalId: string, approve: boolean): Promise<void> {
  await api.post(`/api/v1/cli/approvals/${encodeURIComponent(approvalId)}/decision`, { approve });
}

/**
 * What a secret answer did. `delivered: false`: the value was saved, but the
 * request had ended meanwhile, so the agent that asked was not told.
 */
export interface CliApprovalSecretAnswer {
  delivered: boolean;
}

/**
 * Answer a secret request with its value, which the server writes to the
 * user's vault under the name the request holds, then approves it.
 * `replacing`: the dialog said the value replaces a saved one; without it, a
 * secret saved under the name meanwhile is refused (409 `secret_taken`), not
 * replaced. A 409 `approval_decided` or a 404 means it was answered elsewhere
 * or ran out; a 409 `secret_limit` that the vault is full. Each saves nothing.
 */
export async function submitCliApprovalSecret(
  approvalId: string,
  value: string,
  replacing: boolean,
): Promise<CliApprovalSecretAnswer> {
  const { data } = await api.post<CliApprovalSecretAnswer>(
    `/api/v1/cli/approvals/${encodeURIComponent(approvalId)}/secret`,
    { value, replacing },
  );
  return data;
}

/** A secret answer refused because the vault is full (409 `secret_limit`). */
export function isSecretLimit(err: unknown): boolean {
  return apiErrorObject(err)?.type === 'secret_limit';
}

/** A secret answer refused because the name was saved elsewhere after the dialog said "add" (409 `secret_taken`). */
export function isSecretTaken(err: unknown): boolean {
  return apiErrorObject(err)?.type === 'secret_taken';
}

/**
 * An answer refused because the request no longer waits: answered somewhere
 * else, or run out. A decision has nothing to tell the user, only the list to
 * read again; a secret answer says its value was not saved.
 */
export function answeredElsewhere(err: unknown): boolean {
  const status = apiErrorStatus(err);
  return status === 404 || (status === 409 && !isSecretLimit(err) && !isSecretTaken(err));
}
