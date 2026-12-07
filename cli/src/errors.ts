/** Exit codes are part of the contract: agents branch on them. */
export const Exit = {
  ok: 0,
  error: 1,
  usage: 2,
  auth: 3,
  notFound: 4,
  conflict: 5,
  paused: 6,
  failed: 7,
} as const;

export interface ErrorFacts {
  /** The HTTP status, when a server refused the call. */
  status?: number;
  detail?: unknown;
  /** A structured refusal's kind, for a caller that answers one. */
  reason?: string;
  /** What failed underneath: the connection's own error, for one that did not connect. */
  cause?: unknown;
}

export class CliError extends Error {
  readonly status?: number;
  readonly detail?: unknown;
  readonly reason?: string;

  constructor(
    message: string,
    readonly code: number = Exit.error,
    facts: ErrorFacts = {},
  ) {
    super(message, facts.cause === undefined ? undefined : { cause: facts.cause });
    this.status = facts.status;
    this.detail = facts.detail;
    this.reason = facts.reason;
  }
}

export function usage(message: string): CliError {
  return new CliError(message, Exit.usage);
}

/** Why a connection failed. Node's fetch to a refused ``localhost`` throws an
 *  AggregateError with no message, so its code, or failing that its inner
 *  errors' messages, say what happened. */
function reasons(e: unknown): string[] {
  if (!(e instanceof Error)) return [String(e)];
  const own = e.message || (e as { code?: unknown }).code;
  if (own) return [String(own)];
  return e instanceof AggregateError ? [...new Set(e.errors.flatMap(reasons))] : [];
}

/** What a failed connection says of itself, for a message. */
export function connectionFailure(e: unknown): string {
  return (e instanceof Error && e.cause instanceof Error ? reasons(e.cause).join("; ") : "") || String(e);
}

export function unreachable(where: string, e: unknown): CliError {
  const why = connectionFailure(e);
  return new CliError(`Cannot reach ${where} (${why})`, Exit.error, { reason: "unreachable", cause: e });
}

/** ``reason`` is the refusal's kind: a request that stopped waiting in the app
 *  is a 403 that refuses nothing, so it exits as an error. */
export function exitFor(status: number, reason?: string): number {
  if (reason === "approval_expired") return Exit.error;
  if (status === 401 || status === 403) return Exit.auth;
  if (status === 404) return Exit.notFound;
  // 412: the file changed since the version the caller named.
  if (status === 409 || status === 412) return Exit.conflict;
  if (status === 400 || status === 422) return Exit.usage;
  return Exit.error;
}

/** The sentence a server error carries: FastAPI's ``detail`` as a string, or
 *  the ``message`` of a structured one, shown verbatim. */
export function detailMessage(body: unknown, fallback: string): string {
  if (body && typeof body === "object" && "detail" in body) {
    const detail = (body as { detail: unknown }).detail;
    if (typeof detail === "string") return detail;
    if (detail && typeof detail === "object" && "message" in detail) {
      const message = (detail as { message: unknown }).message;
      if (typeof message === "string") return message;
    }
    if (Array.isArray(detail)) {
      return detail
        .map((d) => (d && typeof d === "object" && "msg" in d ? String((d as { msg: unknown }).msg) : String(d)))
        .join("; ");
    }
  }
  return fallback;
}

/** The kind of a structured refusal: ``detail.type`` from the principal's
 *  refusals, ``detail.code`` from the routes that name theirs that way. */
export function detailReason(body: unknown): string | undefined {
  const detail = body && typeof body === "object" && "detail" in body ? (body as { detail: unknown }).detail : undefined;
  if (!detail || typeof detail !== "object") return undefined;
  const { type, code } = detail as { type?: unknown; code?: unknown };
  if (typeof type === "string") return type;
  return typeof code === "string" ? code : undefined;
}
