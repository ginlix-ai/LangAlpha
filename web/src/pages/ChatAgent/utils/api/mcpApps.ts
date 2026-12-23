/** A connector's own page (an MCP App) shown in the chat: the page, and the calls it makes. */
import { api } from '@/api/client';

/** What a page asks of the frame it is shown in, as its server declared it. */
export interface McpAppPage {
  html: string;
  csp: {
    connectDomains?: unknown;
    resourceDomains?: unknown;
    frameDomains?: unknown;
    baseUriDomains?: unknown;
  };
  permissions: Record<string, unknown>;
  /** False for a page that draws a card of its own. */
  border: boolean;
  /** The server's tools the page may call. */
  tools: string[];
}

/** The call a page is shown for: what every request the page makes is judged by. */
export interface McpAppSource {
  workspaceId: string;
  server: string;
  tool: string;
  /** Which server the name stood for when the call was made. */
  connector: string;
}

const appPath = ({ workspaceId, server }: McpAppSource) =>
  `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/mcp/servers/${encodeURIComponent(server)}/app`;

export async function readMcpAppPage(source: McpAppSource, uri: string): Promise<McpAppPage> {
  const { tool, connector } = source;
  const { data } = await api.post<McpAppPage>(`${appPath(source)}/page`, { tool, connector, uri });
  return data;
}

/** The server's own `CallToolResult`, a failed one included. */
export async function callMcpAppTool(
  source: McpAppSource,
  tool: string,
  args: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const { data } = await api.post<Record<string, unknown>>(`${appPath(source)}/call`, { tool, connector: source.connector, arguments: args });
  return data;
}

/** The server's own `ReadResourceResult`. */
export async function readMcpAppResource(source: McpAppSource, uri: string): Promise<Record<string, unknown>> {
  const { tool, connector } = source;
  const { data } = await api.post<Record<string, unknown>>(`${appPath(source)}/resource`, { tool, connector, uri });
  return data;
}
