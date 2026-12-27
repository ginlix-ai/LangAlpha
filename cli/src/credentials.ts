import { readFileSync } from "node:fs";
import { CliError, Exit, unreachable } from "./errors.js";
import { fetchSameOrigin } from "./http.js";
import { type OAuthLogin, putLogin, readStore, withStoreLock } from "./store.js";
import { CLI_NAME, ENV, invokedProgram, namespace, sourceServer } from "./name.js";

declare const __LA_DEFAULT_SERVER__: string;

/** The server a command talks to when nothing names one: the hosted service in
 *  the build npm publishes, which `build.mjs` defines from
 *  `LANGALPHA_CLI_DEFAULT_SERVER`, and a local server in a build from source. */
export function defaultServer(): string {
  return (typeof __LA_DEFAULT_SERVER__ === "string" && __LA_DEFAULT_SERVER__) || sourceServer;
}
// Refresh this long before the access token runs out, so a call in flight
// never carries one that lapses on the way.
const REFRESH_MARGIN_MS = 30_000;
// Well inside the store lock's staleness, which a refresh holds across this.
const EXCHANGE_TIMEOUT_MS = 15_000;
const SIGN_IN_AGAIN = `Run \`${CLI_NAME} login\` again.`;

/** Where the token a request carries comes from. */
export interface Credential {
  baseUrl: string;
  /** What to tell the user when a 401 stands after ``renew``, if signing in would help. */
  loginHint?: string;
  /** Whether nothing named this server: no flag, no `LANGALPHA_URL`, no saved sign-in. */
  fromDefault?: boolean;
  /** Whether it is a sign-in saved here earlier, not a token named for this run. */
  saved?: boolean;
  token(): Promise<string | undefined>;
  /** After a 401: whether a different token is now on hand to retry with. */
  renew(): Promise<boolean>;
}

export interface CredentialOptions {
  server?: string;
  token?: string;
  env?: NodeJS.ProcessEnv;
}

/** ``--token`` > ``LANGALPHA_TOKEN`` > ``LANGALPHA_TOKEN_FILE`` (what a
 *  computer's agent gets) > a stored login > none, which an oss server takes.
 *  The server is ``--server`` > ``LANGALPHA_URL`` > the stored sign-in's >
 *  this build's default. */
export function resolveCredential(opts: CredentialOptions = {}): Credential {
  const env = opts.env ?? process.env;
  // A job can find a co-installed CLI on the login PATH. It must never
  // inherit that installation's personal token, selected profile or server.
  const job = env.LANGALPHA_SANDBOX_CLI;
  const filePath = env[ENV.tokenFile];
  if (job) {
    // A retired shim may still point at this bundle after an update.
    if (job !== namespace || !invokedProgram) throw new CliError(`${CLI_NAME} is not this computer's configured CLI.`, Exit.auth);
    if (opts.token) {
      // A computer's token file only names the recipient of its own token.
      if (!opts.server) throw new CliError("In a computer job, --token requires --server.", Exit.auth);
      return overTls(fixed(trimUrl(opts.server), opts.token));
    }
    if (!filePath) throw new CliError(`This computer needs ${ENV.tokenFile}.`, Exit.auth);
    return tokenFile(opts.server, filePath);
  }
  // A token paired with a URL belongs to that server. --server alone
  // selects the other server's credentials, never forwards the pair.
  const envUrl = env[ENV.url];
  const server = opts.server || envUrl || undefined;
  const otherServer = opts.server && envUrl && !sameServer(opts.server, envUrl);
  const given = opts.token || (otherServer ? undefined : env[ENV.token]);
  if (given) {
    const named = server ?? readStore().current;
    return overTls({ ...fixed(trimUrl(named ?? defaultServer()), given), fromDefault: !named });
  }
  if (filePath) return tokenFile(server, filePath);
  const store = readStore();
  const named = server ?? store.current;
  const baseUrl = trimUrl(named ?? defaultServer());
  const login = store.servers[baseUrl];
  if (login?.kind === "pat") return overTls({ ...fixed(baseUrl, login.token), loginHint: SIGN_IN_AGAIN, saved: true });
  if (login?.kind === "oauth") return overTls({ ...oauth(baseUrl, login), saved: true });
  return {
    baseUrl,
    fromDefault: !named,
    loginHint: `Sign in with \`${CLI_NAME} login\`, or set ${ENV.token}.`,
    token: async () => undefined,
    renew: async () => false,
  };
}

/** 127.0.0.0/8 as an IPv4-mapped IPv6 address, as URL writes it ([::ffff:7f00:1]). */
const MAPPED_LOOPBACK = /^\[::ffff:7f[0-9a-f]{2}:[0-9a-f]{1,4}\]$/;
/** fc00::/7 (unique local addresses), as URL writes an IPv6 host. */
const UNIQUE_LOCAL = /^\[f[cd][0-9a-f]{2}:/;
/** Name endings that only a private network resolves. */
const PRIVATE_SUFFIXES = [".local", ".lan", ".internal", ".home.arpa", ".ts.net"];

function isLoopback(hostname: string): boolean {
  return (
    hostname === "localhost" ||
    hostname.endsWith(".localhost") ||
    hostname === "[::1]" ||
    /^127\.\d+\.\d+\.\d+$/.test(hostname) ||
    MAPPED_LOOPBACK.test(hostname)
  );
}

/** Whether ``hostname`` (as URL writes it) is on a private network: an IPv4
 *  address in 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 or 100.64.0.0/10, an
 *  IPv6 address in fc00::/7, a name with no dot, or a name ending in `.local`,
 *  `.lan`, `.internal`, `.home.arpa` or `.ts.net`. Link-local addresses and
 *  every other name are not. */
function isPrivateNetwork(hostname: string): boolean {
  const v4 = /^(\d+)\.(\d+)\.\d+\.\d+$/.exec(hostname);
  if (v4) {
    const a = Number(v4[1]);
    const b = Number(v4[2]);
    return a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || (a === 100 && b >= 64 && b <= 127);
  }
  if (hostname.startsWith("[")) return UNIQUE_LOCAL.test(hostname);
  if (!hostname.includes(".")) return hostname !== "";
  const name = hostname.toLowerCase();
  return PRIVATE_SUFFIXES.some((suffix) => name.endsWith(suffix));
}

function allowsHttp(env: NodeJS.ProcessEnv): boolean {
  return env[ENV.allowHttp] === "1" || env[ENV.allowHttp] === "true";
}

/** Whether a secret may go to ``url``: over https; over plain http to this
 *  machine, where nothing on the network can read it; over plain http to a
 *  private-network host (see ``isPrivateNetwork``); or over plain http to any
 *  host when `LANGALPHA_ALLOW_HTTP` is `1` or `true`. */
export function secretSafe(url: string, env: NodeJS.ProcessEnv = process.env): boolean {
  if (!URL.canParse(url)) return false;
  const { protocol, hostname } = new URL(url);
  if (protocol === "https:") return true;
  return protocol === "http:" && (isLoopback(hostname) || isPrivateNetwork(hostname) || allowsHttp(env));
}

let warnedPlainHttp = false;

/** Forget that the plain-http line was written, for a test. */
export function resetPlainHttpWarning(): void {
  warnedPlainHttp = false;
}

/** Once per process, and only to a person at a terminal (an agent running the
 *  CLI must not get the line in its output), say that a login is about to
 *  cross the network unencrypted. */
function warnPlainHttp(url: string): void {
  if (warnedPlainHttp || !process.stderr.isTTY) return;
  warnedPlainHttp = true;
  process.stderr.write(`${new URL(url).origin} is plain http: your login crosses the network unencrypted.\n`);
}

/** Whether this Node sends its fetches through the proxies in its
 *  environment. Node is asked, since the mode has several spellings (a flag,
 *  its negation, ``NODE_OPTIONS``, ``NODE_USE_ENV_PROXY``): a first fetch,
 *  here one that reaches no network, installs the dispatcher every later one
 *  uses, and in this mode that is an ``EnvHttpProxyAgent``. A Node that
 *  keeps its dispatcher elsewhere is read from the spellings instead. */
function envProxyMode(env: NodeJS.ProcessEnv): boolean {
  try {
    void fetch("data:,").catch(() => {});
  } catch {
    // A fetch that cannot be called installs nothing; the spellings decide.
  }
  const dispatcher = (globalThis as Record<symbol, unknown>)[Symbol.for("undici.globalDispatcher.1")];
  if (dispatcher) return (dispatcher as object).constructor.name === "EnvHttpProxyAgent";
  const names = (arg: string) => arg.replace(/_/g, "-").replace(/=.*$/, "") === "--use-env-proxy";
  return env.NODE_USE_ENV_PROXY === "1" || process.execArgv.some(names) || (env.NODE_OPTIONS ?? "").split(/\s+/).some(names);
}

/** Whether Node, started in its environment-proxy mode with an http proxy
 *  set, would send a plain-http request for ``url`` to that proxy rather than
 *  to the host: the mode is on, ``HTTP_PROXY`` is set and ``NO_PROXY`` does
 *  not name the host. ``no_proxy`` is read before ``NO_PROXY``, as Node
 *  reads them, and one that is set but empty still wins.
 *
 *  Node releases and its two transports differ in how they match an entry,
 *  so a host counts as named only where both ``http.request`` and ``fetch``
 *  would pass it by, each read the stricter way: entries split at commas
 *  alone (``http.request`` keeps a space inside an entry, where ``fetch``
 *  splits at it too), ``*`` as the whole value, a bare name or address for
 *  exactly that host, ``.name`` or ``*.name`` (with no port) for a host under
 *  it, and ``name:port`` for that port alone, written as the port is
 *  (``http.request`` compares the text, so ``:08000`` is not ``:8000``). An
 *  IPv6 address is matched by ``http.request`` without its brackets and by
 *  ``fetch`` with them, so it takes both forms (``::1,[::1]``). Anything else
 *  is taken as proxied. */
function viaEnvProxy(url: string, env: NodeJS.ProcessEnv = process.env): boolean {
  if (!envProxyMode(env) || !(env.http_proxy || env.HTTP_PROXY)) return false;
  const { hostname, port } = new URL(url);
  const host = hostname.toLowerCase();
  const noProxy = env.no_proxy ?? env.NO_PROXY ?? "";
  if (noProxy === "*") return false;
  const at = Number(port || 80);
  const entries = noProxy.split(",").map((entry) => entry.trim().toLowerCase()).filter(Boolean);
  const under = (name: string, h: string) => (name.startsWith("*.") || name.startsWith(".")) && h.endsWith(name.replace(/^\*/, ""));
  // http.request: the host without brackets, alone or with the port as text, or under a suffix with no port.
  const bare = host.replace(/^\[(.*)\]$/, "$1");
  const byHttp = entries.some((entry) => entry === bare || entry === `${bare}:${at}` || under(entry, bare));
  // fetch: the host as the URL writes it, with a port read as a number.
  const byFetch = entries.some((entry) => {
    const withPort = entry.match(/^(.+):(\d+)$/);
    if (withPort && Number(withPort[2]) !== at) return false;
    const name = withPort?.[1] ?? entry;
    return host === name || under(name, host);
  });
  return !(byHttp && byFetch);
}

/** Refuse to send a token, code or refresh token to ``url`` unless ``secretSafe``,
 *  and, for plain http, unless an environment proxy would not carry it. Plain
 *  http to a host other than this machine is allowed with a warning on a
 *  terminal. */
export function requireSecretSafe(url: string): void {
  if (!secretSafe(url)) {
    const https = URL.canParse(url) ? `https://${new URL(url).host}` : "the https address";
    throw new CliError(
      `${trimUrl(url)} is plain http to a host outside your private network, so the saved login is not sent to it. Use the https address (${https}), or set ${ENV.allowHttp}=1 to send it anyway.`,
      Exit.auth,
    );
  }
  if (new URL(url).protocol === "http:") {
    if (viaEnvProxy(url)) {
      throw new CliError(
        `${trimUrl(url)} is plain http and Node would send it through the proxy in HTTP_PROXY, so the saved login is not sent. Add ${new URL(url).hostname} to NO_PROXY.`,
        Exit.auth,
      );
    }
    if (!isLoopback(new URL(url).hostname)) warnPlainHttp(url);
  }
}

/** ``cred``, whose token is handed out only for a server ``secretSafe`` takes.
 *  Checked when a token is wanted, not before, so ``logout`` still forgets one. */
function overTls(cred: Credential): Credential {
  return {
    ...cred,
    token: async () => {
      requireSecretSafe(cred.baseUrl);
      return cred.token();
    },
  };
}

// Two installations can share a host and port under different base paths.
function sameServer(a: string, b: string): boolean {
  if (a === b) return true;
  try {
    return trimUrl(new URL(a).href) === trimUrl(new URL(b).href);
  } catch {
    return false;
  }
}

function trimUrl(url: string): string {
  return url.replace(/\/+$/, "");
}

function fixed(baseUrl: string, token: string): Credential {
  return { baseUrl, token: async () => token, renew: async () => false };
}

interface TokenFile {
  token: string;
  base_url?: string;
}

function readTokenFile(path: string): TokenFile | undefined {
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as Partial<TokenFile>;
    if (typeof parsed.token !== "string" || !parsed.token) return undefined;
    return { token: parsed.token, base_url: typeof parsed.base_url === "string" ? parsed.base_url : undefined };
  } catch {
    return undefined;
  }
}

/** The file the server keeps fresh in a computer: read per request, since it
 *  is rewritten under a running command, and again after a 401. Where it is
 *  set, nothing else is used: a computer's command falling back to the
 *  person's own sign-in on that machine would act with all of their rights,
 *  deletes included, and one sending the computer's token to the server
 *  that sign-in names would hand it to a server it was never meant for. */
function tokenFile(server: string | undefined, path: string): Credential {
  const first = readTokenFile(path);
  if (!first) {
    throw new CliError(`${ENV.tokenFile} is set, but ${path} holds no token. Unset it to use your own sign-in.`, Exit.auth);
  }
  // The file names the server its token was issued for; sending the token
  // anywhere else would hand a computer's credential to an unrelated host.
  if (server && first.base_url && !sameServer(server, first.base_url)) {
    throw new CliError(
      `${path} holds a token for ${trimUrl(first.base_url)}, not ${trimUrl(server)}. Drop --server and ${ENV.url}, or unset ${ENV.tokenFile}.`,
      Exit.auth,
    );
  }
  const baseUrl = server ?? first.base_url;
  if (!baseUrl) {
    throw new CliError(`${ENV.tokenFile} is set, but ${path} names no server. Pass --server or set ${ENV.url}.`, Exit.auth);
  }
  // A command can outlive a rotation or a change of server on this computer.
  // Never use a replacement token against the previous server.
  const currentToken = (): string => {
    const next = readTokenFile(path);
    if (!next || (first.base_url && !next.base_url) || (next.base_url && !sameServer(next.base_url, baseUrl))) {
      throw new CliError(`${ENV.tokenFile} no longer holds a token for ${baseUrl}.`, Exit.auth);
    }
    return next.token;
  };
  let used = first.token;
  return {
    baseUrl: trimUrl(baseUrl),
    token: async () => {
      used = currentToken();
      return used;
    },
    renew: async () => currentToken() !== used,
  };
}

function oauth(baseUrl: string, login: OAuthLogin): Credential {
  let current = login;
  const refresh = async (): Promise<boolean> => {
    const next = await refreshLogin(baseUrl, current);
    if (next) current = next;
    return next !== undefined;
  };
  return {
    baseUrl,
    loginHint: SIGN_IN_AGAIN,
    token: async () => {
      if (expiring(current)) await refresh();
      return current.access_token;
    },
    renew: refresh,
  };
}

function expiring(login: OAuthLogin): boolean {
  return login.expires_at - Date.now() < REFRESH_MARGIN_MS;
}

/** Refresh tokens rotate, and agents run `la` side by side: a process
 *  refreshing from the copy it read at start would spend a token another
 *  process already spent. So a refresh runs under the store's lock, from the
 *  stored login, and a login another process saved meanwhile is used as is
 *  while it lasts. None when there is nothing to refresh with, or the
 *  sign-in was removed or replaced since, before the exchange or during it:
 *  what it bought is saved only over the sign-in it spent. */
async function refreshLogin(baseUrl: string, held: OAuthLogin): Promise<OAuthLogin | undefined> {
  return withStoreLock(async () => {
    const stored = readStore().servers[baseUrl];
    if (stored?.kind !== "oauth") return undefined;
    if (stored.access_token !== held.access_token && !expiring(stored)) return stored;
    if (!stored.refresh_token) return undefined;
    let next: OAuthLogin;
    try {
      next = await exchange(stored.token_endpoint, stored.client_id, {
        grant_type: "refresh_token",
        refresh_token: stored.refresh_token,
      });
    } catch (e) {
      // Only the refresh token itself refused ends the sign-in; an issuer
      // that failed or throttled leaves it as it is, to try again.
      if (e instanceof CliError && e.reason === "invalid_grant") {
        throw new CliError(`Your sign-in has ended. ${SIGN_IN_AGAIN}`, Exit.auth, { status: e.status });
      }
      throw e;
    }
    // The lock outlasts any exchange, but one that slept past its staleness
    // was taken over, and the store may hold another sign-in now, or none.
    const now = readStore().servers[baseUrl];
    if (now?.kind !== "oauth") return undefined;
    if (now.refresh_token !== stored.refresh_token) return expiring(now) ? undefined : now;
    putLogin(baseUrl, next);
    return next;
  });
}

/** One grant at the issuer's token endpoint, for a sign-in or a refresh. */
export async function exchange(
  tokenEndpoint: string,
  clientId: string,
  grant: Record<string, string>,
): Promise<OAuthLogin> {
  requireSecretSafe(tokenEndpoint);
  let res: Response;
  try {
    res = await fetchSameOrigin(tokenEndpoint, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({ ...grant, client_id: clientId }),
      signal: AbortSignal.timeout(EXCHANGE_TIMEOUT_MS),
    });
  } catch (e) {
    if (e instanceof CliError) throw e;
    throw unreachable(new URL(tokenEndpoint).origin, e);
  }
  const body = (await res.json().catch((e: unknown) => {
    // An answer that is not JSON is the issuer's; one cut off is the network's.
    if (e instanceof SyntaxError) return {};
    throw unreachable(new URL(tokenEndpoint).origin, e);
  })) as Record<string, unknown>;
  if (!res.ok || typeof body.access_token !== "string") {
    const why = String(body.error_description ?? body.error ?? res.status);
    const reason = typeof body.error === "string" ? body.error : undefined;
    throw new CliError(`Sign-in failed: ${why}`, Exit.auth, { status: res.status, reason });
  }
  const expiresIn = typeof body.expires_in === "number" ? body.expires_in : 300;
  return {
    kind: "oauth",
    access_token: body.access_token,
    // A refresh rotates the refresh token; keep the old one only if none came back.
    refresh_token: typeof body.refresh_token === "string" ? body.refresh_token : grant.refresh_token,
    expires_at: Date.now() + expiresIn * 1000,
    token_endpoint: tokenEndpoint,
    client_id: clientId,
  };
}
