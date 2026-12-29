import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { CliError, Exit } from "../src/errors.js";
import type { Api } from "../src/http.js";
import { CLI_NAME } from "../src/name.js";
import { charts } from "../src/packs/finance/charts.js";

const CHART = "8e12689e-7d11-4b4b-b866-5ed93fbb438c";
const LAYOUT = "69bff363-d125-4057-9ab6-8a013fd09928";
const OPEN = [
  { id: CHART, symbol: "NVDA", timeframe: "1day" },
  { symbol: "AAPL", timeframe: "1hour", layout: { id: LAYOUT } },
  // An older page's chart, which no tab answers for.
  { symbol: "MSFT", timeframe: "1day" },
];
let dir: string;
let printed: () => string;

beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "charts-inspect-"));
  vi.stubEnv("PTC_CHART_VIEWS", undefined);
  vi.stubEnv("LANGALPHA_CHART_SNAPSHOT_DIR", dir);
  vi.stubEnv("LANGALPHA_CHART_VIEWS", JSON.stringify(OPEN));
  const output = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  printed = () => output.mock.calls.flat().join("");
});
afterEach(async () => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  await rm(dir, { force: true, recursive: true });
});

function inspect(json: (method: string, path: string) => Promise<unknown>, asJson = true) {
  return charts[0]!.run({ api: { json } as unknown as Api, args: new Args(new Map(), new Map()), json: asJson, argv: [] });
}

it("captures every chart on screen, a plain one and a layout", async () => {
  await inspect(async (_method, path) => ({ png: "data:image/png;base64,iVBORw==", report: path.split("/").pop() }));
  const { charts: shots, failed } = JSON.parse(printed());
  expect(shots.map((s: { report: string }) => s.report)).toEqual([CHART, LAYOUT]);
  expect(failed).toEqual([]);
  for (const { path } of shots) expect((await readFile(path)).toString("hex")).toBe("89504e47");
});

it("still shows the others when one tab does not answer, and names it", async () => {
  await inspect(async (_method, path) => {
    if (path.endsWith(LAYOUT)) throw new CliError("The tab did not answer.");
    return { png: "data:image/png;base64,iVBORw==", report: "NVDA report" };
  }, false);
  expect(printed()).toContain("NVDA report");
  expect(printed()).toContain("AAPL 1hour layout: The tab did not answer.");
});

it("fails with the way to redraw them when none answers", async () => {
  const none = inspect(async () => { throw new CliError("The tab did not answer."); });
  await expect(none).rejects.toThrow([
    'NVDA 1day chart: The tab did not answer. To redraw it: snapshot("NVDA", "1day", view="user") from chartkit.',
    `AAPL 1hour layout: The tab did not answer. To redraw it: ${CLI_NAME} layouts snapshot FILE --symbol AAPL --view user, with the layout's JSON.`,
  ].join("\n"));
});

it("exits as the refusal does when every chart is refused alike", async () => {
  const signedOut = new CliError("Signed out.", Exit.auth, { status: 401 });
  await expect(inspect(async () => { throw signedOut; })).rejects.toMatchObject({ code: Exit.auth, status: 401 });
  const mixed = inspect(async (_method, path) => { throw path.endsWith(LAYOUT) ? signedOut : new CliError("No answer.", Exit.error, { status: 504 }); });
  await expect(mixed).rejects.toMatchObject({ code: Exit.error, status: undefined });
});

it("still shows the others when one picture cannot be saved", async () => {
  await inspect(async (_method, path) => {
    // The first one's folder is a file, so only its save fails.
    vi.stubEnv("LANGALPHA_CHART_SNAPSHOT_DIR", path.endsWith(CHART) ? import.meta.filename : dir);
    return { png: "data:image/png;base64,iVBORw==", report: `report of ${path.split("/").pop()}` };
  }, false);
  expect(printed()).toContain(`report of ${LAYOUT}`);
  expect(printed()).toContain("NVDA 1day chart: EEXIST");
});

it("says so when the message came with no chart", async () => {
  vi.stubEnv("LANGALPHA_CHART_VIEWS", undefined);
  await expect(inspect(async () => ({}))).rejects.toThrow("The user had no chart on screen");
});
