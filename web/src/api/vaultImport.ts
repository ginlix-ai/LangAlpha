/**
 * What a `.env` import into the vault reads and writes, shared by the Secrets
 * page's own import (`POST /api/v1/mcp/vault/import`) and the approval a
 * computer's `la vault import` asks for (`api/cliApprovals.ts`). Names only:
 * no value ever comes back.
 */
import { apiErrorObject } from '@/api/errors';

/**
 * A line of the text left out, and why. `reason` is the server's code; a code
 * this build has no words for is shown as sent (`SecretImportList`).
 */
export interface SecretImportSkipped {
  name: string;
  reason: string;
}

/** A name the import would write; `exists`: the vault holds one, whose value it replaces. */
export interface SecretImportCandidate {
  name: string;
  exists: boolean;
}

export interface SecretImportPreview {
  /** Sorted by name. */
  secrets: SecretImportCandidate[];
  skipped: SecretImportSkipped[];
  /** How many more new names the vault takes; the preview lists past it. */
  remaining_slots: number;
}

export interface SecretImportResult {
  created: string[];
  replaced: string[];
  skipped: SecretImportSkipped[];
}

/** The refusals an import names by `code`, as the server writes them. */
export type SecretImportRefusal =
  | { code: 'nothing_to_import'; message: string; skipped: SecretImportSkipped[] }
  /** Only an import, never a preview: the new names chosen would not fit. */
  | { code: 'secret_limit'; message: string; max: number; remaining_slots: number }
  /** Only an import: `names` were saved since the preview, which listed them as new. */
  | { code: 'secret_taken'; message: string; names: string[] };

const REFUSAL_CODES: ReadonlySet<unknown> = new Set(['nothing_to_import', 'secret_limit', 'secret_taken']);

/** The refusal `err` carries when it is one of those, else null. */
export function secretImportRefusal(err: unknown): SecretImportRefusal | null {
  const detail = apiErrorObject(err);
  return REFUSAL_CODES.has(detail?.code) ? (detail as SecretImportRefusal) : null;
}
