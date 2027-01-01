import * as z from 'zod/mini';

/**
 * Client-side validation for user-configured MCP servers — a mirror of the
 * backend Pydantic validators in `src/server/models/mcp_server.py` and the
 * SSRF/secret policy in `src/harness/core/mcp_sanitize.py`. Keep the two in
 * sync: the backend is authoritative (it re-validates everything), but matching
 * here gives instant feedback and avoids round-tripping obviously-bad input.
 *
 * Discriminated on `transport`:
 *   - stdio → command (any non-empty word; it runs in the user's own sandbox),
 *     args, env (no headers/url)
 *   - sse/http → url (https-only, SSRF-hardened), headers (no command/args/env)
 *
 * env/header values are either a single `${vault:NAME}` reference or a plain
 * literal — a bare `${VAR}`/`$VAR` host-env placeholder is rejected (it would
 * never resolve for a workspace server, exactly like the backend).
 */

// ---------------------------------------------------------------------------
// Shared constants — mirror the backend single-source-of-truth values.
// ---------------------------------------------------------------------------

export const NAME_RE = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;
export const ENV_KEY_RE = /^[A-Za-z_][A-Za-z0-9_-]{0,127}$/;

// A copy of the backend's rule (`sandbox_name_error` and `_PY_KEYWORDS` in
// `src/server/models/mcp_server.py`): Python 3.13's hard keywords, written out.
// Soft keywords (`match`, `type`, `case`, `_`) are legal module names.
const PYTHON_KEYWORDS: ReadonlySet<string> = new Set([
  'False', 'None', 'True', 'and', 'as', 'assert', 'async', 'await', 'break',
  'class', 'continue', 'def', 'del', 'elif', 'else', 'except', 'finally', 'for',
  'from', 'global', 'if', 'import', 'in', 'is', 'lambda', 'nonlocal', 'not',
  'or', 'pass', 'raise', 'return', 'try', 'while', 'with', 'yield',
]);
const RUNTIME_MODULE = 'mcp_client';

/** What is wrong with something typed, as the copy that says it. The form
 *  passes it to `t`, so a refusal reads in the user's language. */
export interface Problem {
  key: string;
  values?: Record<string, unknown>;
}

/** Why a server name is refused. */
export type ServerNameError = 'shape' | 'runtimeModule' | 'dunder' | 'keyword';

export const NAME_ERROR_KEY: Record<ServerNameError, string> = {
  shape: 'mcp:modal.nameShape',
  runtimeModule: 'mcp:modal.nameReservedRuntime',
  dunder: 'mcp:modal.nameReservedDunder',
  keyword: 'mcp:modal.nameReservedKeyword',
};

/**
 * Why the sandbox reserves `name`, or null. A server name is also the Python
 * module its tool wrappers are generated into, beside the runtime's own
 * `mcp_client`. Mirrors `sandbox_name_error` in the backend model.
 */
function sandboxNameError(name: string): Exclude<ServerNameError, 'shape'> | null {
  if (name === RUNTIME_MODULE) return 'runtimeModule';
  if (name.startsWith('__')) return 'dunder';
  if (PYTHON_KEYWORDS.has(name)) return 'keyword';
  return null;
}

/**
 * Why a server cannot be saved under `name`, or null. `keepName` is the name
 * the row is already saved under: like the backend, which checks reserved
 * names only where a name is introduced, an edit keeps a name the sandbox
 * reserved after it was saved.
 */
export function serverNameError(
  name: string,
  keepName?: string | null,
): ServerNameError | null {
  if (!NAME_RE.test(name)) return 'shape';
  return name === keepName ? null : sandboxNameError(name);
}

/**
 * Rename a `NAME_RE`-legal name the sandbox reserves into one it accepts
 * (mirrors the backend's `_unreserve`): `class` → `class_server`, `__init__` →
 * `init__`, and a dunder with nothing after its underscores → `server`.
 */
export function unreserveName(name: string): string {
  let cand = name;
  if (cand.startsWith('__')) {
    cand = cand.replace(/^_+/, '');
    if (!cand) return 'server';
    if (/^[0-9]/.test(cand)) cand = `_${cand}`;
  }
  if (cand === RUNTIME_MODULE || PYTHON_KEYWORDS.has(cand)) cand = `${cand}_server`;
  return cand;
}

// Ordered for the transport picker: http leads because a remote service is the
// common case, and sse sits beside it as the legacy form of the same thing.
export const TRANSPORTS = ['http', 'sse', 'stdio'] as const;
export const EXPOSURE_MODES = ['summary', 'compact', 'detailed'] as const;

export const DESCRIPTION_MAX = 512;
export const INSTRUCTION_MAX = 1024;

// Extract vault names from a value (global, for ref collection / display).
const VAULT_REF_GLOBAL_RE = /\$\{vault:([A-Za-z_][A-Za-z0-9_]{0,127})\}/g;
// A bare host-env placeholder like `${VAR}` or `$VAR` — never resolves.
const BARE_ENV_RE = /\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/;

// ---------------------------------------------------------------------------
// Value-level validation (env + headers)
// ---------------------------------------------------------------------------

/**
 * Why an env, header or arg value is refused, as the copy key that says it, or
 * null. The value may EMBED well-formed `${vault:NAME}` refs:
 * `Authorization: Bearer ${vault:TOKEN}` is the shape an auth header takes
 * almost everywhere, bulk import writes `--flag=${vault:NAME}`, and the backend
 * and the sandbox both substitute refs in place (`_validate_secret_value`,
 * `_resolve_vault_refs`). What is refused is a malformed ref and a host-env
 * placeholder, which would never resolve for a workspace server.
 */
export function secretValueProblem(value: string): string | null {
  const stripped = (value ?? '').replace(VAULT_REF_GLOBAL_RE, '');
  if (stripped.includes('${vault:')) return 'mcp:modal.secretRefMalformed';
  if (BARE_ENV_RE.test(stripped)) return 'mcp:modal.hostVariable';
  return null;
}

const SCHEME_WORD_RE = /^(?:bearer|basic|token)?$/i;

/**
 * `value` when it holds nothing but `${vault:NAME}` refs (an auth scheme word
 * in front is allowed, so `Bearer ${vault:T}` survives), else ''. A ref is
 * only a name and safe to keep around; anything typed beside one may be a key.
 */
export function refsOnlyValue(value: string): string {
  const rest = value.replace(VAULT_REF_GLOBAL_RE, '');
  return rest !== value && SCHEME_WORD_RE.test(rest.trim()) ? value : '';
}

/** Collect the sorted, de-duplicated vault names referenced by a value map. */
export function collectVaultRefs(mapping: Record<string, string> | undefined): string[] {
  const names = new Set<string>();
  for (const value of Object.values(mapping ?? {})) {
    for (const m of (value ?? '').matchAll(VAULT_REF_GLOBAL_RE)) {
      names.add(m[1]);
    }
  }
  return [...names].sort();
}

const secretMapSchema = (kind: 'env' | 'header') =>
  z.record(z.string(), z.string()).check(z.superRefine((mapping, ctx) => {
    // HTTP field names are case-insensitive and the relay folds them, so two
    // spellings of one header would put the value nobody configured on the
    // wire. Mirrors `_validate_header_map`; env names are case-sensitive.
    if (kind === 'header') {
      const seen = new Set<string>();
      for (const key of Object.keys(mapping)) {
        const folded = key.toLowerCase();
        if (seen.has(folded)) {
          ctx.addIssue({
            code: 'custom',
            message: 'mcp:modal.duplicateHeader',
            path: [key],
          });
        }
        seen.add(folded);
      }
    }
    for (const [key, value] of Object.entries(mapping)) {
      if (!ENV_KEY_RE.test(key)) {
        ctx.addIssue({
          code: 'custom',
          message: kind === 'header' ? 'mcp:modal.headerNameInvalid' : 'mcp:modal.envKeyInvalid',
          path: [key],
        });
      }
      const problem = secretValueProblem(value);
      if (problem) ctx.addIssue({ code: 'custom', message: problem, path: [key] });
    }
  }));

// ---------------------------------------------------------------------------
// URL policy (sse/http) — SSRF hardening, mirrors `validate_remote_url`.
// ---------------------------------------------------------------------------

/** Why the address policy refuses a remote address, by what the user changes. */
export type RemoteUrlProblem =
  | 'required' | 'scheme' | 'local' | 'userinfo' | 'secret' | 'malformed';

const URL_PROBLEM_KEY: Record<RemoteUrlProblem, string> = {
  required: 'mcp:modal.urlRequired',
  scheme: 'mcp:modal.urlScheme',
  local: 'mcp:modal.urlLocal',
  userinfo: 'mcp:modal.urlUserinfo',
  secret: 'mcp:modal.urlSecret',
  malformed: 'mcp:modal.urlMalformed',
};

/**
 * Returns null if the URL passes the policy, else what to change.
 *
 * Policy: https only, no userinfo, no secrets/placeholders, and host must not
 * be localhost / *.local / *.internal / *.localhost nor a literal private,
 * loopback, link-local (incl. 169.254.169.254 metadata), reserved, multicast,
 * or unspecified IP.
 *
 * An `http://` address that https alone would not rescue is refused for what
 * still blocks it: told to switch the scheme, the user of `http://localhost`
 * would only meet the next refusal.
 */
export function remoteUrlProblem(raw: string): RemoteUrlProblem | null {
  if (!raw) return 'required';
  // Brace forms only (`${vault:NAME}`, `${VAR}`, unclosed `${`): bare `$word`
  // is a legitimate URL convention (OData `/$batch`, `?$filter=`) and is inert
  // downstream. Mirrors validate_remote_url in models/mcp_server.py.
  if (raw.includes('${')) return 'secret';

  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    return 'malformed';
  }

  const { protocol } = parsed;
  if (protocol !== 'https:' && protocol !== 'http:') return 'scheme';
  if (parsed.username || parsed.password) return 'userinfo';

  const host = parsed.hostname.toLowerCase().replace(/\.+$/, '');
  if (
    host === 'localhost' ||
    host.endsWith('.local') ||
    host.endsWith('.internal') ||
    host.endsWith('.localhost') ||
    isDisallowedIp(host.replace(/^\[|\]$/g, ''))
  ) {
    return 'local';
  }
  return protocol === 'http:' ? 'scheme' : null;
}

/**
 * Canonicalize a non-canonical numeric IPv4 host (decimal/hex/octal integer or
 * short-dotted form) to dotted-quad, mirroring the C `inet_aton` the sandbox
 * resolver uses — e.g. "2130706433", "0x7f000001", "0177.0.0.1", "127.1" all →
 * "127.0.0.1". Returns null for anything that isn't a pure numeric IPv4 form
 * (real hostnames, IPv6, malformed input), which then falls through unchanged.
 */
function inetAtonToV4(host: string): string | null {
  if (!/^[0-9a-fA-FxX.]+$/.test(host)) return null;
  const parts = host.split('.');
  if (parts.length === 0 || parts.length > 4) return null;
  const nums: number[] = [];
  for (const p of parts) {
    let n: number;
    if (/^0[xX][0-9a-fA-F]+$/.test(p)) n = parseInt(p, 16);
    else if (/^0[0-7]+$/.test(p)) n = parseInt(p, 8);
    else if (/^[0-9]+$/.test(p)) n = parseInt(p, 10);
    else return null;
    if (!Number.isFinite(n) || n < 0) return null;
    nums.push(n);
  }
  const n = nums.length;
  let value: number;
  if (n === 1) {
    value = nums[0];
  } else {
    // Leading parts are single octets; the final part fills the remaining bytes.
    for (let i = 0; i < n - 1; i++) if (nums[i] > 255) return null;
    if (nums[n - 1] > Math.pow(256, 4 - (n - 1)) - 1) return null;
    value = nums[n - 1];
    for (let i = n - 2; i >= 0; i--) value += nums[i] * Math.pow(256, 3 - i);
  }
  if (value < 0 || value > 0xffffffff) return null;
  return [(value >>> 24) & 255, (value >>> 16) & 255, (value >>> 8) & 255, value & 255].join('.');
}

/** Block loopback / private / link-local / metadata / reserved literal IPs. */
function isDisallowedIp(host: string): boolean {
  // Canonicalize non-canonical numeric forms (integer/hex/octal/short-dotted)
  // the resolver would accept, so e.g. 2130706433 / 0x7f000001 can't slip past.
  const canon = inetAtonToV4(host);
  if (canon) host = canon;
  // IPv4 dotted-quad
  const v4 = host.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (v4) {
    const octets = v4.slice(1).map(Number);
    const [a, b] = octets;
    if (octets.some((o) => o > 255)) return true; // malformed → reject
    if (a === 0) return true; // unspecified / "this host"
    if (a === 10) return true; // private
    if (a === 127) return true; // loopback
    if (a === 169 && b === 254) return true; // link-local incl. 169.254.169.254
    if (a === 172 && b >= 16 && b <= 31) return true; // private
    if (a === 192 && b === 168) return true; // private
    if (a === 100 && b >= 64 && b <= 127) return true; // CGNAT (shared)
    if (a >= 224) return true; // multicast (224-239) + reserved/future (240-255)
    return false;
  }
  // IPv6 — block loopback, unspecified, ULA (fc/fd), link-local (fe80::).
  if (host.includes(':')) {
    const h = host.toLowerCase();
    if (h === '::1' || h === '::') return true;
    if (h.startsWith('fc') || h.startsWith('fd')) return true;
    if (h.startsWith('fe80')) return true;
    // IPv4-mapped (::ffff:a.b.c.d), which URL writes in hex: re-check the embedded v4.
    const mapped = h.match(/^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/);
    if (mapped) return isDisallowedIp(mapped.slice(1).map((part) => parseInt(part, 16)).flatMap((n) => [n >> 8, n & 255]).join('.'));
    return false;
  }
  return false;
}

// ---------------------------------------------------------------------------
// The server-definition schema — discriminated on transport.
// ---------------------------------------------------------------------------

// Shape only: whether the sandbox reserves the name depends on the name the
// row is saved under, which `validateMcpServer` is told and the schema is not.
const nameField = z.string().check(z.regex(NAME_RE, NAME_ERROR_KEY.shape));

const descriptionField = z._default(z.string().check(z.maxLength(DESCRIPTION_MAX, 'mcp:modal.textTooLong')), '');
const instructionField = z._default(z.string().check(z.maxLength(INSTRUCTION_MAX, 'mcp:modal.textTooLong')), '');
const exposureField = z._default(z.enum(EXPOSURE_MODES), 'summary');
// Off (default) = tool discovery runs secret-less. On = resolve vault secrets
// during discovery (for servers that need auth even to list tools).
const discoveryUsesSecretsField = z._default(z.boolean(), false);

const urlField = z.string().check(z.superRefine((url, ctx) => {
  const problem = remoteUrlProblem(url);
  if (problem) ctx.addIssue({ code: 'custom', message: URL_PROBLEM_KEY[problem] });
}));

// stdio args: literals + embedded `${vault:NAME}` refs are fine; a malformed
// vault ref or a bare host-env placeholder is rejected (mirrors env/header).
// The check sits inside the default: `.check()` on a default copies its def,
// which freezes one `[]` that every parse would then share.
const argsField = z._default(
  z.array(z.string()).check(
    z.superRefine((args, ctx) => {
      args.forEach((arg, i) => {
        const problem = secretValueProblem(arg);
        if (problem) ctx.addIssue({ code: 'custom', message: problem, path: [i] });
      });
    }),
  ),
  [],
);

const stdioSchema = z.object({
  name: nameField,
  transport: z.literal('stdio'),
  command: z.string().check(
    z.trim(),
    z.minLength(1, 'mcp:modal.commandRequired'),
    z.maxLength(256, 'mcp:modal.textTooLong'),
  ),
  args: argsField,
  env: z._default(secretMapSchema('env'), {}),
  description: descriptionField,
  instruction: instructionField,
  tool_exposure_mode: exposureField,
  discovery_uses_secrets: discoveryUsesSecretsField,
});

const sseSchema = z.object({
  name: nameField,
  transport: z.literal('sse'),
  url: urlField,
  headers: z._default(secretMapSchema('header'), {}),
  description: descriptionField,
  instruction: instructionField,
  tool_exposure_mode: exposureField,
  discovery_uses_secrets: discoveryUsesSecretsField,
});

const httpSchema = z.object({
  name: nameField,
  transport: z.literal('http'),
  url: urlField,
  headers: z._default(secretMapSchema('header'), {}),
  description: descriptionField,
  instruction: instructionField,
  tool_exposure_mode: exposureField,
  discovery_uses_secrets: discoveryUsesSecretsField,
});

// Per-transport schema lookup for the form-level validator (which validates the
// chosen branch directly to keep error paths simple in the modal).
const SCHEMA_BY_TRANSPORT = {
  stdio: stdioSchema,
  sse: sseSchema,
  http: httpSchema,
} as const;

export interface FieldProblem extends Problem {
  path: string;
}

/**
 * Validate a raw form object, returning either ok or the list of errors. Each
 * check's `message` is the copy key that says it, and one with no words of its
 * own (a value of the wrong type) is simply not usable. `keepName` is the
 * name an edited row is saved under (see `serverNameError`).
 */
export function validateMcpServer(
  input: unknown,
  { keepName = null }: { keepName?: string | null } = {},
):
  | { ok: true }
  | { ok: false; errors: FieldProblem[] } {
  const transport = (input as { transport?: keyof typeof SCHEMA_BY_TRANSPORT })?.transport;
  const schema = (transport && SCHEMA_BY_TRANSPORT[transport]) || stdioSchema;
  const result = schema.safeParse(input, { error: () => 'mcp:modal.invalidValue' });
  const errors: FieldProblem[] = result.success
    ? []
    : result.error.issues.map((i) => ({
        path: i.path.map(String).join('.'),
        key: i.message,
        values: { name: String(i.path.at(-1)), max: 'maximum' in i ? i.maximum : undefined },
      }));
  // A name that already failed the shape has that one message, not two.
  const name = (input as { name?: unknown } | null)?.name;
  if (typeof name === 'string' && NAME_RE.test(name)) {
    const reserved = serverNameError(name, keepName);
    if (reserved) errors.unshift({ path: 'name', key: NAME_ERROR_KEY[reserved], values: { name } });
  }
  return errors.length ? { ok: false, errors } : { ok: true };
}
