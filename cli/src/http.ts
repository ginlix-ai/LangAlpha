import { displayName } from "./name.js";
import type { Credential } from "./credentials.js";
import { rawResponse } from "./rawHttp.js";
import { CliError, detailMessage, detailReason, Exit, exitFor, unreachable } from "./errors.js";

declare const __LA_VERSION__: string;
export const VERSION = typeof __LA_VERSION__ === "string" ? __LA_VERSION__ : "dev";

/** The command a request came from inside a computer, so the server can tell
 *  which conversation ran it. Set in every agent command's environment. */
const CALL_ENV = "LIVEFS_CALL_ID";

/** A path whose interpolated ids are encoded, once, here: callers hold raw ids. */
export function p(strings: TemplateStringsArray, ...ids: string[]): string {
  return strings.reduce((path, part, i) => path + part + (i < ids.length ? encodeURIComponent(ids[i]!) : ""), "");
}

export type Query = Record<string, string | number | boolean | undefined>;

export interface RequestOptions {
  query?: Query;
  /** JSON, or raw bytes sent as they are. */
  body?: unknown;
  /** Defaults to ``application/json`` for JSON and ``application/octet-stream`` for bytes. */
  contentType?: string;
  /** Headers beyond the ones every call carries (``If-Match``). */
  headers?: Record<string, string>;
  accept?: string;
  /** Send no token: asking how to sign in must not first try to refresh a
   *  sign-in that may be the reason for asking. */
  anonymous?: boolean;
}

/** Clock and pause the approval wait runs on, replaceable so a test need not sleep. */
export interface ApprovalClock {
  now(): number;
  sleep(ms: number): Promise<void>;
}

/** Redirects followed within one origin before the request is given up on. */
const MAX_REDIRECTS = 5;

/** A redirect to another origin, refused. Carries origins only: the target's
 *  path and query may hold a one-time value and are no use to the reader. */
export class RedirectRefused extends CliError {
  constructor(
    readonly from: string,
    readonly to: string,
    status: number,
  ) {
    super(RedirectRefused.describe(from, to), Exit.error, { status });
  }

  private static describe(from: string, to: string): string {
    const a = new URL(from);
    const b = new URL(to);
    // The first request already went out in the clear, so it is not followed; the user retries with https.
    if (a.protocol === "http:" && b.protocol === "https:" && a.hostname === b.hostname) {
      return `The server at ${from} wants https. Run the command again with ${to}.`;
    }
    return `The server at ${from} redirected to ${to}. If that is the right address, run the command again with it.`;
  }
}

/** ``fetch`` that follows a redirect only within the origin the request was
 *  sent to. A request may carry a token, an authorization code or a refresh
 *  token, and a redirect to another host would hand it to one nobody named. */
export async function fetchSameOrigin(url: string | URL, init: RequestInit = {}): Promise<Response> {
  let at = new URL(url);
  let req = init;
  for (let hops = 0; ; hops++) {
    const res = await fetch(at, { ...req, redirect: "manual" });
    const location = res.headers.get("location");
    if (res.status < 300 || res.status > 399 || location === null) return res;
    await res.body?.cancel();
    const next = new URL(location, at);
    if (next.origin !== at.origin) {
      throw new RedirectRefused(at.origin, next.origin, res.status);
    }
    if (hops >= MAX_REDIRECTS) throw new CliError(`${at.origin} redirected the request too many times`, Exit.error, { status: res.status });
    // As fetch itself would: a 303, or a 301 or 302 after a POST, is asked again by GET, without the body.
    const method = (req.method ?? "GET").toUpperCase();
    if (res.status === 303 ? method !== "HEAD" : (res.status === 301 || res.status === 302) && method === "POST") {
      const headers = new Headers(req.headers);
      headers.delete("content-type");
      req = { ...req, method: "GET", body: undefined, headers };
    }
    at = next;
  }
}

/** Where the approval lines go: one line, with its newline, on stderr unless a caller says otherwise. */
export type Notify = (line: string) => void;
const realNotify: Notify = (line) => void process.stderr.write(line);

const realClock: ApprovalClock = { now: () => Date.now(), sleep: (ms) => new Promise((r) => setTimeout(r, ms)) };
/** A pending answer faster than this means the server is not holding the request. */
const FAST_PENDING_MS = 2_000;
const PENDING_PAUSE_MS = 1_000;
/** On a success that took the user's OK in the app, naming that approval. */
const APPROVED_HEADER = "x-langalpha-approved";
/** Where the user answers an approval, in both lines that mention it. */
const THE_APP = `the ${displayName} app`;

/** Minutes until the request expires, for the waiting line only. Measured
 *  from the reply's own `Date` when it has one, since the machine's clock may
 *  drift; minutes rather than a clock time, since the machine's timezone is
 *  rarely the user's. */
function minutesLeft(res: Response, expiresAt: unknown, localNow: number): string {
  const serverNow = Date.parse(res.headers.get("date") ?? "");
  const ms = Date.parse(String(expiresAt)) - (Number.isNaN(serverNow) ? localNow : serverNow);
  const minutes = Number.isNaN(ms) ? 1 : Math.max(1, Math.round(ms / 60_000));
  return minutes === 1 ? "1 minute" : `${minutes} minutes`;
}

export class Api {
  constructor(
    readonly credential: Credential,
    private readonly clock: ApprovalClock = realClock,
    private readonly notify: Notify = realNotify,
  ) {}

  get baseUrl(): string {
    return this.credential.baseUrl;
  }

  async json<T>(method: string, path: string, opts: RequestOptions = {}): Promise<T> {
    const text = await (await this.send(method, path, opts)).text();
    if (!text) throw new CliError(`${method} ${path} answered with no body`, Exit.error);
    return JSON.parse(text) as T;
  }

  /** The answer's bytes, whatever they are. */
  async bytes(method: string, path: string, opts: RequestOptions = {}): Promise<Uint8Array> {
    const res = await this.send(method, path, { accept: "*/*", ...opts });
    return new Uint8Array(await res.arrayBuffer());
  }

  /** A call whose answer carries nothing the caller reads. */
  async call(method: string, path: string, opts: RequestOptions = {}): Promise<void> {
    const res = await this.send(method, path, opts);
    await res.body?.cancel();
  }

  /** The raw response once it is a success; an error otherwise. A request the
   *  server holds for the user's approval comes back pending each time the
   *  server stops holding it, and is sent again, identically, naming the
   *  approval the last answer named, until the server answers it some other
   *  way. The server alone decides when it has expired. A success the user
   *  approved says so on stderr, since an OK given while the server held the
   *  first send leaves no other trace that the user was asked. */
  async send(method: string, path: string, opts: RequestOptions = {}): Promise<Response> {
    let approval: string | undefined;
    for (;;) {
      const started = this.clock.now();
      const res = await this.once(method, path, opts, approval);
      if (res.ok) {
        if (res.headers.get(APPROVED_HEADER)) this.notify(`The user approved this in ${THE_APP}.\n`);
        return res;
      }
      const text = await res.text().catch(() => "");
      const body = parse(text);
      const pending = res.status === 403 ? pendingDetail(body) : undefined;
      if (!pending) throw httpError(res, text, body, this.credential);
      if (approval === undefined) {
        const left = minutesLeft(res, pending.expires_at, this.clock.now());
        this.notify(`${detailMessage(body, `Waiting for your approval in ${THE_APP}`)} (expires in ${left})…\n`);
      }
      approval = pending.approval_id;
      if (this.clock.now() - started < FAST_PENDING_MS) await this.clock.sleep(PENDING_PAUSE_MS);
    }
  }

  /** One send, and once more when a 401 meets a credential with a different
   *  token to offer. */
  private async once(method: string, path: string, opts: RequestOptions, approval?: string): Promise<Response> {
    const extra: Record<string, string> = approval ? { "x-langalpha-approval": approval } : {};
    const res = await this.attempt(method, path, opts, extra);
    if (res.status !== 401 || opts.anonymous) return res;
    try {
      if (!(await this.credential.renew())) return res;
    } catch (error) {
      // The caller never gets this response to consume it. Preserve the
      // credential error even if the server has closed the stream.
      await res.body?.cancel().catch(() => {});
      throw error;
    }
    await res.body?.cancel();
    return this.attempt(method, path, opts, extra);
  }

  private async attempt(
    method: string,
    path: string,
    opts: RequestOptions,
    extra: Record<string, string>,
  ): Promise<Response> {
    const url = new URL(`${this.baseUrl}${path}`);
    // A path the server handed back (a download's own route) is joined to the
    // server's address as text, and must not turn it into another host's.
    if (url.origin !== new URL(this.baseUrl).origin) {
      throw new CliError(`Refusing to send a request for ${this.baseUrl} to ${url.origin}`, Exit.error);
    }
    for (const [k, v] of Object.entries(opts.query ?? {})) {
      if (v !== undefined) url.searchParams.set(k, String(v));
    }
    const headers: Record<string, string> = {
      ...opts.headers,
      ...extra,
      accept: opts.accept ?? "application/json",
      "user-agent": `langalpha-cli/${VERSION}`,
    };
    const token = opts.anonymous ? undefined : await this.credential.token();
    if (token) headers.authorization = `Bearer ${token}`;
    const call = process.env[CALL_ENV];
    if (call) headers["x-langalpha-call"] = call;
    const raw = opts.body instanceof Uint8Array;
    if (raw) headers["content-type"] = opts.contentType ?? "application/octet-stream";
    else if (opts.body !== undefined) headers["content-type"] = opts.contentType ?? "application/json";
    try {
      // Bytes go by node:http, which sends the caller's buffer as it is.
      if (raw) return await rawResponse(url, { method, headers, body: opts.body as Uint8Array });
      return await fetchSameOrigin(url, {
        method,
        headers,
        body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
      });
    } catch (e) {
      if (e instanceof CliError) throw e;
      throw unreachable(this.baseUrl, e);
    }
  }
}

function parse(text: string): unknown {
  try {
    return text ? JSON.parse(text) : undefined;
  } catch {
    return undefined;
  }
}

/** The detail of a request still waiting on the user's answer. */
function pendingDetail(body: unknown): { approval_id: string; expires_at: unknown } | undefined {
  if (detailReason(body) !== "approval_pending") return undefined;
  const { approval_id, expires_at } = (body as { detail: { approval_id?: unknown; expires_at?: unknown } }).detail;
  return typeof approval_id === "string" ? { approval_id, expires_at } : undefined;
}

function httpError(res: Response, text: string, body: unknown, credential: Credential): CliError {
  let message = detailMessage(body, text.trim() || `HTTP ${res.status}`);
  if (res.status === 401 && credential.loginHint) message = `${message}. ${credential.loginHint}`;
  const retry = res.headers.get("retry-after");
  if (res.status === 429 && retry) message = `${message} (retry after ${retry}s)`;
  const reason = detailReason(body);
  return new CliError(message, exitFor(res.status, reason), { status: res.status, detail: body, reason });
}
