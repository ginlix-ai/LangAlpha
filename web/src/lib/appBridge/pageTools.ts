import { useQuery, type QueryClient } from '@tanstack/react-query';
import { apiErrorObject, retryUnlessClientError } from '@/api/errors';
import { api } from '@/api/client';
import { queryKeys } from '@/lib/queryKeys';
import { preferencesSettled } from '@/hooks/usePreferenceKey';
import type { BridgeParams } from '@/packs/slots/bridge';
import { BadRequest } from './entries';
import { isToolScope, PAID_MARK, paidLimit, type ErrorCode, type Scope } from './protocol';

// The user's connectors as a page reads them: the tools it declares beside its
// other scopes, as `mcp:<server>/<tool>`, what the server says of each, and a
// call to one. The server decides what may be called at all
// (`services/mcp_page_reads`); what the user allowed is kept with the page's
// other grants (`useAppScopes`).

/** What the server says of one tool a page declared. */
export interface ToolVerdict {
  server: string;
  /** As the page spells it. */
  tool: string;
  /** As its server does: what the user's answer is kept by and a call says, since the page's spelling can come to mean another tool. */
  name: string;
  /** `open` is the platform's own data and needs no leave; `read` only reads; `ask` may do more, and is the user's to allow by name; `paid` costs credits, allowed with a daily limit. */
  access: 'open' | 'read' | 'ask' | 'paid' | 'refused';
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
 * nothing says it only reads is marked `!`, and leave to spend `$`, so a tool
 * that stops being known as a read, or comes to cost, asks again too.
 */
export const toolGrant = (v: ToolVerdict): string => `${toolScope(v.server, v.name)}@${v.connector ?? ''}${v.access === 'ask' ? '!' : v.access === 'paid' ? PAID_MARK : ''}`;

export const toolAllowed = (v: ToolVerdict | undefined, granted: ReadonlySet<string>): boolean =>
  !!v && (v.access === 'open' || (v.access !== 'refused' && granted.has(toolGrant(v)) && (v.access !== 'paid' || paidLimit(granted) !== null)));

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

const SERVER_CODES: readonly ErrorCode[] = ['reauth', 'rate', 'refused', 'tool', 'failed', 'unavailable', 'scope', 'limit'];
const serverCode = (code: unknown): ErrorCode | undefined => SERVER_CODES.find((c) => c === code);

function asToolError(error: unknown): unknown {
  const detail = apiErrorObject(error);
  const code = serverCode(detail?.code);
  return code ? new ToolCallError(code, String(detail?.message ?? '')) : error;
}

/** `mcp.call`'s parameters, checked. */
export interface ToolCall {
  scope: Scope;
  server: string;
  tool: string;
  args: Record<string, unknown>;
  /** How often the page asks again, in ms, when it says. */
  every: number | null;
}

export function parseToolCall(params: BridgeParams): ToolCall {
  const { server, tool, arguments: args = {}, every } = params;
  if (typeof server !== 'string' || typeof tool !== 'string' || !isToolScope(toolScope(server, tool))) {
    throw new BadRequest('mcp.call needs a server and a tool.');
  }
  if (typeof args !== 'object' || args === null || Array.isArray(args)) throw new BadRequest('arguments must be an object.');
  return { scope: toolScope(server, tool), server, tool, args: args as Record<string, unknown>, every: typeof every === 'number' && every > 0 ? every : null };
}

/** One tool's data as the page gets it, for a tool the user allows as it is asked and still as it answers. Throws `ToolCallError`. */
export async function callPageTool(
  { scope, server, args, every }: ToolCall,
  { workspaceId, grantKey, asked, granted, queryClient }: {
    workspaceId: string;
    /** What the page's grants are kept under, which the server reads its limit from. */
    grantKey: string | null;
    asked: readonly Scope[];
    /** What the user allows now. */
    granted: () => ReadonlySet<string>;
    queryClient: QueryClient;
  },
): Promise<{ data: unknown; asOf: string }> {
  const verdict = (await queryClient.fetchQuery(verdictsQuery(workspaceId, asked.filter(isToolScope)))).get(scope);
  if (!verdict || verdict.access === 'refused') {
    throw new ToolCallError(serverCode(verdict?.code) ?? 'refused', verdict?.reason ?? `${server} could not be checked`);
  }
  const check = () => {
    if (!toolAllowed(verdict, granted())) throw new ToolCallError('scope', `The user has not allowed this page to use ${verdict.label}.`);
  };
  check();
  if (verdict.access === 'paid') {
    // The server spends by what it has saved, which Allow may still be on its way to.
    await preferencesSettled(queryClient);
    check();
  }
  const { connector, name } = verdict;
  try {
    const answer = await queryClient.fetchQuery({
      // Each page's own where the user's leave is part of the call, or one page's
      // refusal would answer another's. Paid data is as old as the page lets it get.
      queryKey: queryKeys.appBridge.tool(workspaceId, server, connector, name, verdict.access === 'open' ? args : { args, page: grantKey, ...(verdict.access === 'paid' && { every }) }),
      queryFn: async () => {
        check(); // Offline, it waited here for the connection.
        const { data } = await api.post<{ data: unknown; as_of: string }>(
          `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/mcp/page-reads/call`,
          { server, tool: name, connector, arguments: args, allowed_by_name: verdict.access === 'ask', ...(verdict.access === 'paid' && { page: grantKey, ...(every && { every_s: every / 1000 }) }) },
        );
        return { data: data.data, asOf: data.as_of };
      },
      staleTime: verdict.access === 'open' ? DATA_FRESH_MS : ANSWER_FRESH_MS,
      retry: false,
    });
    check();
    return answer;
  } catch (error) {
    throw asToolError(error);
  }
}

/** What a page's paid data cost over the last 24 hours, in credits. */
export function usePageSpend(workspaceId: string | null, grantKey: string, enabled: boolean): number | undefined {
  const { data } = useQuery({
    queryKey: queryKeys.appBridge.spend(grantKey),
    queryFn: async () => {
      const { data } = await api.get<{ credits: number }>(
        `/api/v1/workspaces/${encodeURIComponent(workspaceId ?? '')}/mcp/page-reads/spend`,
        { params: { page: grantKey } },
      );
      return data.credits;
    },
    enabled: enabled && !!workspaceId,
    staleTime: 0,
  });
  return data;
}
