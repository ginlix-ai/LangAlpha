import { NAME_RE, TRANSPORTS, EXPOSURE_MODES, unreserveName, type Problem } from './mcpSchemas';

/**
 * Client-side parser for the de-facto-standard `mcpServers` JSON blob (Claude
 * Desktop / Cursor / etc.), mirroring `parse_mcp_servers_payload` in
 * `src/server/models/mcp_server.py`. The backend re-parses authoritatively on
 * bulk import; this powers the add-modal "paste-to-fill" and the import-modal
 * count preview so users get instant feedback.
 *
 * Shape accepted: `{ "mcpServers": { "<name>": { ... } } }`, a bare
 * `{ name: def }` map, or a single self-naming server object.
 */

type Transport = (typeof TRANSPORTS)[number];
type Exposure = (typeof EXPOSURE_MODES)[number];

export interface ParsedImportServer {
  originalName: string;
  name: string;
  renamed: boolean;
  transport: Transport;
  command: string;
  args: string[];
  url: string;
  env: Record<string, string>;
  headers: Record<string, string>;
  description: string;
  instruction: string;
  toolExposureMode: Exposure;
  /** Set when the entry can't be normalized (uncoercible name / no transport). */
  error?: Problem;
}

export interface ParseResult {
  servers: ParsedImportServer[];
  /** Top-level failure (not valid JSON, or no servers found). */
  error?: Problem;
}

const TRANSPORT_ALIASES: Record<string, Transport> = {
  stdio: 'stdio',
  http: 'http',
  streamablehttp: 'http',
  streamable: 'http',
  sse: 'sse',
};

/**
 * Coerce an arbitrary server key into a legal MCP name, exactly as the
 * backend's `coerce_mcp_name` does. The `u` flag makes the replacement run per
 * code point the way Python's does: without it an emoji is two UTF-16 units
 * and becomes `__`, so the preview named a server the import never creates.
 */
export function coerceMcpName(raw: string): { name: string | null; renamed: boolean } {
  if (!raw || typeof raw !== 'string') return { name: null, renamed: false };
  let cand = raw.replace(/[^0-9A-Za-z_]/gu, '_');
  if (/^[0-9]/.test(cand)) cand = `_${cand}`;
  cand = cand.slice(0, 64);
  if (!cand || !NAME_RE.test(cand)) return { name: null, renamed: false };
  cand = unreserveName(cand);
  return { name: cand, renamed: cand !== raw };
}

/** Map a standard-config `type`/`transport` value to our transport enum. */
export function normalizeTransport(
  raw: unknown,
  hasCommand: boolean,
  hasUrl: boolean,
): Transport | null {
  if (typeof raw === 'string' && raw.trim()) {
    const key = raw.toLowerCase().replace(/[^a-z]/g, '');
    return TRANSPORT_ALIASES[key] ?? null;
  }
  if (hasCommand && !hasUrl) return 'stdio';
  if (hasUrl && !hasCommand) return 'http';
  return null;
}

function asStringMap(v: unknown): Record<string, string> {
  if (!v || typeof v !== 'object' || Array.isArray(v)) return {};
  const out: Record<string, string> = {};
  for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
    if (typeof val === 'string') out[k] = val;
  }
  return out;
}

function normalizeEntry(rawName: string, body: unknown): ParsedImportServer {
  const blank: ParsedImportServer = {
    originalName: rawName,
    name: rawName,
    renamed: false,
    transport: 'stdio',
    command: '',
    args: [],
    url: '',
    env: {},
    headers: {},
    description: '',
    instruction: '',
    toolExposureMode: 'summary',
  };

  const { name, renamed } = coerceMcpName(rawName);
  if (name === null) {
    return { ...blank, error: { key: 'mcp:import.badName' } };
  }
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return { ...blank, name, renamed, error: { key: 'mcp:import.notObject', values: { name: rawName } } };
  }

  const def = body as Record<string, unknown>;
  const rawType = def.type ?? def.transport ?? def.transportType;
  const transport = normalizeTransport(rawType, !!def.command, !!def.url);
  if (transport === null) {
    const error: Problem = rawType
      ? { key: 'mcp:import.unknownType', values: { name: rawName, type: JSON.stringify(rawType) } }
      : { key: 'mcp:import.noTransport', values: { name: rawName } };
    return { ...blank, name, renamed, error };
  }

  const exposure = EXPOSURE_MODES.includes(def.tool_exposure_mode as Exposure)
    ? (def.tool_exposure_mode as Exposure)
    : 'summary';

  return {
    ...blank,
    name,
    renamed,
    transport,
    command: transport === 'stdio' && typeof def.command === 'string' ? def.command : '',
    args:
      transport === 'stdio' && Array.isArray(def.args)
        ? def.args.filter((a): a is string => typeof a === 'string')
        : [],
    url: transport !== 'stdio' && typeof def.url === 'string' ? def.url : '',
    env: transport === 'stdio' ? asStringMap(def.env) : {},
    headers: transport !== 'stdio' ? asStringMap(def.headers) : {},
    description: typeof def.description === 'string' ? def.description : '',
    instruction: typeof def.instruction === 'string' ? def.instruction : '',
    toolExposureMode: exposure,
  };
}

// The three shapes a config can be written in, read once so the parse below and
// `mapImportServers` can never disagree about which object is which server.
const SERVERS_MAP_KEYS = ['mcpServers', 'mcp_servers', 'servers'];
const SELF_NAMING_FIELDS = ['command', 'url', 'type', 'transport', 'args', 'headers', 'env'];

function selfNaming(obj: Record<string, unknown>): boolean {
  return typeof obj.name === 'string' && SELF_NAMING_FIELDS.some((k) => k in obj);
}

/** Find the `{ name: def }` map inside a parsed config object. */
function unwrapServersMap(payload: unknown): Record<string, unknown> {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return {};
  const obj = payload as Record<string, unknown>;
  for (const key of SERVERS_MAP_KEYS) {
    const inner = obj[key];
    if (inner && typeof inner === 'object' && !Array.isArray(inner)) {
      return inner as Record<string, unknown>;
    }
  }
  if (selfNaming(obj)) return { [obj.name as string]: obj };
  return obj;
}

/**
 * A copy of the payload with `fn` applied to each raw server definition, left
 * in the shape the config was written in. The caller edits one server's values
 * without having to know which of the three shapes it is looking at, and the
 * payload keeps every field this parser does not model. `rename` moves a
 * definition to another name, in its place.
 */
export function mapImportServers(
  payload: unknown,
  fn: (rawName: string, def: unknown) => unknown,
  rename: (rawName: string) => string = (rawName) => rawName,
): unknown {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return payload;
  const obj = payload as Record<string, unknown>;
  const mapEach = (map: Record<string, unknown>) =>
    Object.fromEntries(Object.entries(map).map(([k, v]) => [rename(k), fn(k, v)]));
  for (const key of SERVERS_MAP_KEYS) {
    const inner = obj[key];
    if (inner && typeof inner === 'object' && !Array.isArray(inner)) {
      return { ...obj, [key]: mapEach(inner as Record<string, unknown>) };
    }
  }
  if (selfNaming(obj)) return fn(obj.name as string, obj);
  // A bare map whose server took one of the wrapper's names would be read as
  // the wrapper, and the other servers lost.
  const map = mapEach(obj);
  return SERVERS_MAP_KEYS.some((key) => key in map) ? { mcpServers: map } : map;
}

/** Normalize an already-parsed JSON object into server entries. */
export function normalizeMcpServers(payload: unknown): ParseResult {
  const map = unwrapServersMap(payload);
  const servers = Object.entries(map).map(([k, v]) => normalizeEntry(k, v));
  if (servers.length === 0) {
    return { servers: [], error: { key: 'mcp:import.noServers' } };
  }
  return { servers };
}

/** Parse raw JSON text from a textarea into normalized server entries. */
export function parseMcpServersJson(text: string): ParseResult {
  const trimmed = (text || '').trim();
  if (!trimmed) return { servers: [], error: { key: 'mcp:import.noServers' } };
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    return { servers: [], error: { key: 'mcp:import.notJson' } };
  }
  return normalizeMcpServers(parsed);
}
