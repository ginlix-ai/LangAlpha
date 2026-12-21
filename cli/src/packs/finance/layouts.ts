import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { CLI_NAME, ENV } from "../../name.js";
import { CliError, usage } from "../../errors.js";
import { p } from "../../http.js";
import { print, table } from "../../output.js";
import { type Command, command } from "../../commands/command.js";

const path = "/api/v1/users/me/market-layouts";
interface Entry {
  id: string;
  revision: number;
  layout: { name: string };
}

async function readLayout(file: string): Promise<unknown> {
  const source = await readFile(file, "utf8");
  try { return JSON.parse(source); } catch { throw usage("Expected a JSON layout file."); }
}

export const layouts: Command[] = [
  command({
    words: ["layouts", "snapshot"],
    operands: ["file"],
    summary: "render a private MarketView draft and print the PNG path and sizing report",
    flags: {
      symbol: { type: "string", value: "TICKER", help: "ticker for $symbol (defaults to the open chart)" },
      view: { type: "string", value: "VIEW", help: "user for visible dates, desktop or mobile for preset sizes" },
      select: { type: "string", value: "PANEL:CHOICE", help: "click a month (YYYY-MM) or 1-based panel button before capture" },
      width: { type: "string", value: "PX", help: "chart area width" },
      height: { type: "string", value: "PX", help: "chart area height" },
      theme: { type: "string", value: "THEME", help: "light or dark" },
    },
    async run({ args, json }) {
      const layout = await readLayout(args.op("file"));
      function dimension(key: "width" | "height") {
        const value = args.str(key);
        if (value === undefined) return;
        if (!/^[1-9]\d*$/.test(value)) throw usage("Expected positive pixel dimensions.");
        return Number(value);
      }
      const input = JSON.stringify({
        layout, symbol: args.str("symbol")?.toUpperCase(), view: args.str("view"), select: args.str("select"),
        width: dimension("width"), height: dimension("height"), theme: args.str("theme"),
      });
      let result: { path: string; report: string };
      try {
        const output = execFileSync("python3", ["-m", "chartkit.layout_snapshot"], {
          input, encoding: "utf8", stdio: "pipe", timeout: 115000,
        });
        result = JSON.parse(output.trim().split("\n").pop()!);
      } catch (error) {
        throw new CliError((error as { stderr?: string }).stderr?.trim() || String(error));
      }
      print(json, result, () => result.path + "\n" + result.report);
    },
  }),
  command({
    words: ["layouts", "inspect"],
    summary: "capture the visible layout from the MarketView tab that sent this message",
    flags: { current: { type: "bool", help: "use the originating layout" } },
    async run({ api, args, json }) {
      if (!args.has("current")) throw usage(`Use ${CLI_NAME} layouts inspect --current.`);
      const views = JSON.parse(process.env.LANGALPHA_CHART_VIEWS || process.env.PTC_CHART_VIEWS || "[]");
      const id = views.reverse().find((v: {layout?: {id?: string}}) => v.layout?.id)?.layout.id;
      if (!id) throw usage(`No open layout in this message. Use ${CLI_NAME} layouts snapshot on the layout JSON.`);
      const { png, report } = await api.json<{png: string; report: string}>(
        "POST", p`/api/v1/users/me/market-layouts/inspect/${id}`, { body: {} });
      const dir = resolve(process.env.LANGALPHA_CHART_SNAPSHOT_DIR || process.env.PTC_CHART_SNAPSHOT_DIR || ".agents/charts");
      await mkdir(dir, { recursive: true });
      const file = resolve(dir, "layout-live-" + randomUUID() + ".png");
      await writeFile(file, Buffer.from(png.slice(png.indexOf(",") + 1), "base64"), { mode: 0o600, flag: "wx" });
      print(json, { path: file, report }, () => file + "\n" + report);
    },
  }),
  command({
    words: ["layouts", "list"],
    summary: "personal MarketView layouts and pending previews (revision 0)",
    async run({ api, json }) {
      const rows = await api.json<Entry[]>("GET", path);
      print(json, rows, () => table(rows.map(r => ({ id: r.id, revision: r.revision, name: r.layout.name })),
        ["id", "revision", "name"]));
    },
  }),
  command({
    words: ["layouts", "get"],
    operands: ["id"],
    summary: "print the layout JSON for editing (--json includes revision and history)",
    async run({ api, args, json }) {
      const row = await api.json<Entry>("GET", p`/api/v1/users/me/market-layouts/${args.op("id")}`);
      print(json, row, () => JSON.stringify(row.layout, null, 2));
    },
  }),
  command({
    words: ["layouts", "publish"],
    operands: ["file"],
    summary: "publish a private MarketView preview for the user to save (finance pack)",
    flags: {
      "replace-preview": { type: "string", value: "ID", help: "revise a pending preview in place" },
      seen: { type: "string", value: "TIME", help: "updated_at from layouts get ID --json, required with --replace-preview" },
      update: { type: "string", value: "ID", help: "propose changes to this saved layout" },
      revision: { type: "string", value: "N", help: "the revision you edited, required with --update" },
      symbol: { type: "string", value: "TICKER", help: "open the preview on this ticker" },
    },
    async run({ api, args, json }) {
      const target = args.str("update");
      const revision = args.str("revision");
      const draft = args.str("replace-preview");
      const seen = args.str("seen");
      if (!!draft !== !!seen || (draft && target)) {
        throw usage("Use --replace-preview ID and --seen TIME together, without --update.");
      }
      if (!!target !== !!revision || (revision && !/^[1-9]\d*$/.test(revision))) {
        throw usage("For a revision, pass --update ID and --revision N together.");
      }
      const layout = await readLayout(args.op("file"));
      const body = { layout, draft_id: draft, draft_updated_at: seen, target_id: target, base_revision: revision ? Number(revision) : undefined };
      const preview = await api.json<Entry & { path: string }>("POST", path + "/previews", { body });
      const symbol = args.str("symbol");
      if (symbol) preview.path += "&symbol=" + encodeURIComponent(symbol.toUpperCase());
      print(json, preview, () => `Preview ${preview.id}\n${preview.path}\nThe user can save it in MarketView.`);
    },
  }),
];

// The standalone CLI can point at any server. Inside a computer, advertise
// these commands only when the turn's server runs the finance pack.
if (process.env[ENV.tokenFile] && !process.env.LANGALPHA_MARKET_LAYOUTS) {
  for (const command of layouts) command.hidden = true;
}
