import { useQuery, type QueryClient } from '@tanstack/react-query';
import { apiErrorObject, retryUnlessClientError } from '@/api/errors';
import { api } from '@/api/client';
import { queryKeys } from '@/lib/queryKeys';
import type { BridgeParams } from '@/packs/slots/bridge';
import { BadRequest } from './entries';
import { isToolScope, type ErrorCode, type Scope } from './protocol';

// The user's connectors as a page reads them: the tools it declares beside its
// other scopes, as `mcp:<server>/<tool>`, what the server says of each, and a
// call to one. The server decides what may be called at all
// (`services/mcp_page_reads`); what the user allowed is kept with the page's
// other grants (`useAppScopes`).

/** What the server says of one tool a page declared. */
export interface ToolVerdict {
  server: string;
  tool: string;
  /** `open` is the platform's own data and needs no leave; `read` only reads; `ask` may do more, and is the user's to allow by name. */
  access: 'open' | 'read' | 'ask' | 'refused';
  /** Which connector the name stands for now; null when none answers to it. */
  connector: string | null;
  /** The connector's name for a person. */
  label: string;
  reason: string | null;
  code: string | null;
}

/** The call that reaches a tool. Not in the methods table: it is gated by the tool it names, not by a scope of its own. */
export const TOOL_METHOD = 'mcp.call';

export type ToolVerdicts = ReadonlyMap<Scope, ToolVerdict>;

const NONE: ToolVerdicts = new Map();
/** How long an answer serves the same call again, from any frame in the tab. */
const ANSWER_FRESH_MS = 15_000;
/** The same for the platform's own data, which the platform pays the work of. */
const DATA_FRESH_MS = 60_000;
/** How long a verdict stands: a connector signed in to again is noticed within this. */
const VERDICT_FRESH_MS = 60_000;

const toolScope = (server: string, tool: string): Scope => `mcp:${server}/${tool}`;

function splitScope(scope: Scope): { server: string; tool: string } {
  const at = scope.indexOf('/');
  return { server: scope.slice('mcp:'.length, at), tool: scope.slice(at + 1) };
}

/**
 * What the user's answer for a tool is kept as. It names the connector, so a
 * server name given to another connector asks again; and one allowed though
 * nothing says it only reads is marked, so a tool that stops being known as a
 * read asks again too.
 */
export const toolGrant = (scope: Scope, v: ToolVerdict): string => `${scope}@${v.connector ?? ''}${v.access === 'ask' ? '!' : ''}`;

export const toolAllowed = (scope: Scope, v: ToolVerdict | undefined, granted: ReadonlySet<string>): boolean =>
  !!v && (v.access === 'open' || (v.access !== 'refused' && granted.has(toolGrant(scope, v))));

function verdictsQuery(workspaceId: string, scopes: readonly Scope[]) {
  const asked = [...scopes].sort();
  return {
    queryKey: queryKeys.appBridge.tools(workspaceId, asked),
    queryFn: async (): Promise<ToolVerdicts> => {
      const { data } = await api.post<{ tools: ToolVerdict[] }>(
        `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/mcp/page-reads/tools`,
        { tools: asked.map(splitScope) },
      );
      return new Map(data.tools.map((v) => [toolScope(v.server, v.tool), v]));
    },
    staleTime: VERDICT_FRESH_MS,
    retry: retryUnlessClientError,
  };
}

/** The server's word on each tool among `asked`; empty until it is in, and for a frame with no workspace. */
export function useToolVerdicts(workspaceId: string | null, asked: readonly Scope[]): ToolVerdicts {
  const tools = asked.filter(isToolScope);
  const { data } = useQuery({ ...verdictsQuery(workspaceId ?? '', tools), enabled: !!workspaceId && tools.length > 0 });
  return data ?? NONE;
}

/** A call the page is refused or that gave no data, in the code its script reads. */
export class ToolCallError extends Error {
  constructor(readonly code: ErrorCode, message: string) {
    super(message);
  }
}

const SERVER_CODES: readonly ErrorCode[] = ['reauth', 'rate', 'refused', 'tool', 'failed', 'unavailable'];
const serverCode = (code: unknown): ErrorCode | undefined => SERVER_CODES.find((c) => c === code);

function asToolError(error: unknown): unknown {
  const detail = apiErrorObject(error);
  const code = serverCode(detail?.code);
  return code ? new ToolCallError(code, String(detail?.message ?? '')) : error;
}

/** `mcp.call`'s parameters, checked. */
export interface ToolCall { scope: Scope; server: string; tool: string; args: Record<string, unknown> }

export function parseToolCall(params: BridgeParams): ToolCall {
  const { server, tool, arguments: args = {} } = params;
  if (typeof server !== 'string' || typeof tool !== 'string' || !isToolScope(toolScope(server, tool))) {
    throw new BadRequest('mcp.call needs a server and a tool.');
  }
  if (typeof args !== 'object' || args === null || Array.isArray(args)) throw new BadRequest('arguments must be an object.');
  return { scope: toolScope(server, tool), server, tool, args: args as Record<string, unknown> };
}

/** One tool's data as the page gets it, for a tool the user allowed. Throws `ToolCallError`. */
export async function callPageTool(
  { scope, server, tool, args }: ToolCall,
  { workspaceId, asked, granted, queryClient }: {
    workspaceId: string;
    asked: readonly Scope[];
    granted: ReadonlySet<string>;
    queryClient: QueryClient;
  },
): Promise<{ data: unknown; asOf: string }> {
  const verdict = (await queryClient.fetchQuery(verdictsQuery(workspaceId, asked.filter(isToolScope)))).get(scope);
  if (!verdict || verdict.access === 'refused') {
    throw new ToolCallError(serverCode(verdict?.code) ?? 'refused', verdict?.reason ?? `${server} could not be checked`);
  }
  if (!toolAllowed(scope, verdict, granted)) throw new ToolCallError('scope', `The user has not allowed this page to use ${verdict.label}.`);
  const { connector } = verdict;
  try {
    return await queryClient.fetchQuery({
      queryKey: queryKeys.appBridge.tool(workspaceId, connector, tool, args),
      queryFn: async () => {
        const { data } = await api.post<{ data: unknown; as_of: string }>(
          `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/mcp/page-reads/call`,
          { server, tool, connector, arguments: args, allowed_by_name: verdict.access === 'ask' },
        );
        return { data: data.data, asOf: data.as_of };
      },
      staleTime: verdict.access === 'open' ? DATA_FRESH_MS : ANSWER_FRESH_MS,
      retry: false,
    });
  } catch (error) {
    throw asToolError(error);
  }
}
