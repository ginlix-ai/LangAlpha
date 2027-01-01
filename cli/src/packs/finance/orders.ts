import { CLI_NAME, ENV } from "../../name.js";
import { p } from "../../http.js";
import { print } from "../../output.js";
import { type Command, command } from "../../commands/command.js";
import { paged } from "../../commands/driveApi.js";

interface KeptFile {
  name: string;
  /** `memo v3`, or when a file with no version was kept. */
  version: string;
  path: string;
  /** The workspace `path` is in; none for a Drive file. */
  workspace_id?: string | null;
}

interface KeptPlan {
  plan_id: string;
  name: string;
  reason: string;
  edited: boolean;
  files: KeptFile[];
}

interface PastOrder {
  order_id: string;
  proposed_at: string;
  /** The order in words, worded by the server. */
  summary: string;
  status: string;
  filled?: string | null;
  mode?: string | null;
  approval: string;
  sent_under?: string | null;
  reason?: string | null;
  files: KeptFile[];
  plan?: KeptPlan | null;
  changes: {
    at: string;
    action: string;
    terms: string;
    /** The plan that let it out; `plan` is the one it follows. */
    sent_under?: string | null;
    reason?: string | null;
    files: KeptFile[];
    plan?: KeptPlan | null;
  }[];
}

function heading(order: PastOrder): string {
  const state = order.filled ? `${order.status}, filled ${order.filled}` : order.status;
  return `${order.proposed_at.slice(0, 10)} ${order.mode ? `${order.mode} ` : ""}${order.summary}: ${state}`;
}

function named(files: KeptFile[]): string {
  return files.map((f) => `${f.name} (${f.version})`).join(", ");
}

/** What one change asked for, and why. */
function changed(change: PastOrder["changes"][number]): string {
  const asked = [change.action, change.terms].filter(Boolean).join(" ");
  const under = change.sent_under ? `, sent under ${change.sent_under}` : "";
  return `${change.at.slice(0, 10)} ${asked}${under}${change.reason ? `: ${change.reason}` : ""}`;
}

function brief(order: PastOrder): string {
  const lines = [`${order.order_id} ${heading(order)}`];
  if (order.reason) lines.push(`  reason: ${order.reason}`);
  if (order.plan) lines.push(`  plan: ${order.plan.name}`);
  if (order.files.length) lines.push(`  files: ${named(order.files)}`);
  lines.push(...order.changes.map((change) => `  then: ${changed(change)}`));
  return lines.join("\n");
}

function files(kept: KeptFile[]): string[] {
  return kept.map((f) => `  ${f.name} (${f.version}), from ${f.path}${f.workspace_id ? ` in workspace ${f.workspace_id}` : ""}`);
}

function thesis(plan: KeptPlan): string[] {
  return [
    `plan: ${plan.name} (plan_id ${plan.plan_id})`,
    `  ${plan.reason}`,
    ...(plan.edited ? ["  (written before the user changed the plan's limits)"] : []),
    ...files(plan.files),
  ];
}

function full(order: PastOrder): string {
  const lines = [heading(order), `approval: ${order.approval}${order.sent_under ? `, ${order.sent_under}` : ""}`];
  if (order.reason) lines.push(`reason: ${order.reason}`);
  if (order.files.length) lines.push("files:", ...files(order.files));
  if (order.plan) lines.push(...thesis(order.plan));
  for (const change of order.changes) {
    lines.push(changed(change), ...files(change.files), ...(change.plan ? thesis(change.plan) : []));
  }
  return lines.join("\n");
}

const path = "/api/v1/users/me/past-orders";

export const orders: Command[] = [
  command({
    words: ["orders", "list"],
    summary: "orders the app sent or followed, at every brokerage, open ones first: what became of each, why it was placed, and the files and plan it rested on",
    flags: {
      symbol: { type: "string", value: "TICKER", help: "only this ticker, its options included" },
      limit: { type: "int", value: "N", help: "at most this many (default 20)" },
    },
    async run({ api, args, json }) {
      const found = await paged<PastOrder>(args.int("limit") ?? 20, 100, async (limit, cursor) => {
        const page = await api.json<{ items: PastOrder[]; next_cursor?: string | null }>("GET", path, {
          query: { symbol: args.str("symbol"), limit, cursor },
        });
        return { items: page.items, next: page.next_cursor };
      });
      if (found.next && !json) process.stderr.write("More orders remain; pass --limit to see more.\n");
      print(json, found, () => found.items.map(brief).join("\n") || "(none)");
    },
  }),
  command({
    words: ["orders", "show"],
    operands: ["id"],
    summary: `one order in full, by the id \`${CLI_NAME} orders list\` shows: how it was approved, its reason, its files and versions, its plan's thesis, and each change made to it`,
    async run({ api, args, json }) {
      const order = await api.json<PastOrder>("GET", p`/api/v1/users/me/past-orders/${args.op("id")}`);
      print(json, order, () => full(order));
    },
  }),
];

// As for `layouts`: advertised in a computer only where the finance pack runs.
if (process.env[ENV.tokenFile] && !process.env.LANGALPHA_MARKET_LAYOUTS) {
  for (const command of orders) command.hidden = true;
}
