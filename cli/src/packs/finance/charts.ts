import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { CLI_NAME, ENV } from "../../name.js";
import { CliError, Exit, usage } from "../../errors.js";
import { type Api, p } from "../../http.js";
import { print } from "../../output.js";
import { type Command, command } from "../../commands/command.js";

/** A chart on the user's screen as they sent the turn's message. */
interface OpenChart {
  /** What the tab answers to. */
  view: string;
  name: string;
  layout: boolean;
  /** How to get a picture of it when the tab gives none. */
  redraw: string;
}

export function openCharts(): OpenChart[] {
  const views = JSON.parse(process.env.LANGALPHA_CHART_VIEWS || process.env.PTC_CHART_VIEWS || "[]") as
    { id?: string; symbol?: string; timeframe?: string; layout?: { id?: string } }[];
  return views.flatMap((v) => {
    const view = v.layout?.id ?? v.id;
    if (!view) return [];
    const redraw = v.layout ? `${CLI_NAME} layouts snapshot FILE --symbol ${v.symbol} --view user, with the layout's JSON`
      : `snapshot("${v.symbol}", "${v.timeframe}", view="user") from chartkit`;
    return [{ view, layout: !!v.layout, name: `${v.symbol} ${v.timeframe} ${v.layout ? "layout" : "chart"}`, redraw }];
  });
}

export interface Shot {
  path: string;
  report: string;
}

/** Ask the tab showing `chart` for a picture of it, and save that beside the turn's other snapshots. */
export async function capture(api: Api, chart: OpenChart): Promise<Shot> {
  const { png, report } = await api.json<{ png: string; report: string }>(
    "POST", p`/api/v1/users/me/market-layouts/inspect/${chart.view}`, { body: {} });
  const dir = resolve(process.env.LANGALPHA_CHART_SNAPSHOT_DIR || process.env.PTC_CHART_SNAPSHOT_DIR || ".agents/charts");
  await mkdir(dir, { recursive: true });
  const path = resolve(dir, `${chart.layout ? "layout" : "chart"}-live-${randomUUID()}.png`);
  await writeFile(path, Buffer.from(png.slice(png.indexOf(",") + 1), "base64"), { mode: 0o600, flag: "wx" });
  return { path, report };
}

export const charts: Command[] = [
  command({
    words: ["charts", "inspect"],
    summary: "capture the charts on the user's screen as they see them, and print each PNG path and report",
    async run({ api, json }) {
      const open = openCharts();
      if (!open.length) throw usage("The user had no chart on screen when they sent this message.");
      const shots: Shot[] = [];
      const failed: string[] = [];
      const refusals: CliError[] = [];
      // One at a time: the server takes one capture per user.
      for (const chart of open) {
        try {
          shots.push(await capture(api, chart));
        } catch (error) {
          // A picture that would not save counts too: the others still print.
          if (!(error instanceof Error)) throw error;
          refusals.push(error instanceof CliError ? error : new CliError(error.message));
          failed.push(`${chart.name}: ${error.message} To redraw it: ${chart.redraw}.`);
        }
      }
      // Refused alike, as when signed out, they exit as that refusal does.
      if (!shots.length) {
        const { code, status } = refusals[0]!;
        const alike = refusals.every((r) => r.code === code && r.status === status);
        throw new CliError(failed.join("\n"), alike ? code : Exit.error, alike ? { status } : {});
      }
      print(json, { charts: shots, failed }, () => [...shots.map((s) => `${s.path}\n${s.report}`), ...failed].join("\n\n"));
    },
  }),
];

// The standalone CLI can point at any server. Inside a computer, advertise
// these commands only when the turn's server runs the finance pack.
if (process.env[ENV.tokenFile] && !process.env.LANGALPHA_MARKET_LAYOUTS) {
  for (const command of charts) command.hidden = true;
}
