import { usage } from "../errors.js";
import { p } from "../http.js";
import { print } from "../output.js";
import { type Command, command, WORKSPACE } from "./command.js";
import { resolveWorkspace } from "./workspaces.js";

interface Verdict {
  server: string;
  tool: string;
  access: "open" | "read" | "ask" | "paid" | "refused";
  label: string;
  reason: string | null;
  credits: number | null;
}

/** Two decimals, rounded up: what it writes is a most. (`roundingMode` is newer than the types here.) */
const AT_MOST = { maximumFractionDigits: 2, roundingMode: "ceil" };

/** What a page that calls the tool can expect, in one line. */
export function saidOf(v: Verdict, priced: boolean): string {
  const name = `${v.server}/${v.tool}`;
  switch (v.access) {
    case "open":
      return `${name}: a page can read it itself through la.mcp, with no automation; the user is not asked.`;
    case "read":
      return `${name}: a page can read it itself through la.mcp, with no automation, once the user allows ${v.label}.`;
    case "ask":
      return `${name}: a page can call it itself through la.mcp, with no automation, once the user allows this tool by name; nothing says it only reads.`;
    case "paid":
      return `${name}: paid. A page can call it itself through la.mcp, with no automation, once the user sets a daily limit for it. ${
        v.credits === null
          ? priced
            ? "Its price could not be read here. For a catalog read, alexandria_library_search shows it."
            : "Pass the call's arguments to see its price."
          : `This call costs up to ${v.credits.toLocaleString("en-US", AT_MOST)} credits each time the page buys it.`
      }`;
    case "refused":
      return `${name}: a page may not call it: ${v.reason ?? "refused"}.`;
  }
}

function parseArguments(text: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    value = undefined;
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) throw usage("the call's arguments must be a JSON object");
  return value as Record<string, unknown>;
}

export const dashboard: Command[] = [
  command({
    words: ["dashboard", "check"],
    summary: "whether a dashboard page may call an MCP tool itself, and what the call costs",
    operands: ["server/tool", "arguments?"],
    flags: { workspace: { ...WORKSPACE, required: true } },
    async run({ api, args, json }) {
      // Only the first slash parts them: a tool's own name may hold one.
      const [, server, tool] = /^([^/]+)\/(.+)$/.exec(args.op("server/tool")) ?? [];
      if (!server || !tool) throw usage("name the tool as <server>/<tool>");
      const given = args.opt("arguments");
      const workspace = await resolveWorkspace(api, args.str("workspace")!);
      const res = await api.json<{ tools: Verdict[] }>("POST", p`/api/v1/workspaces/${workspace}/mcp/page-reads/tools`, {
        body: { tools: [{ server, tool, ...(given !== undefined && { arguments: parseArguments(given) }) }] },
      });
      print(json, res.tools[0], () => saidOf(res.tools[0]!, given !== undefined));
    },
  }),
];
