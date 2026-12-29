import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { layouts } from "../src/packs/finance/layouts.js";
import type { Api } from "../src/http.js";

afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

it("only advertises layouts in computer jobs that carry the finance pack", async () => {
  vi.stubEnv("LANGALPHA_TOKEN_FILE", "token");
  vi.stubEnv("LANGALPHA_MARKET_LAYOUTS", undefined);
  vi.resetModules();
  const hidden = await import("../src/packs/finance/layouts.js");
  expect(hidden.layouts.every(c => c.hidden)).toBe(true);
  vi.stubEnv("LANGALPHA_MARKET_LAYOUTS", "1");
  vi.resetModules();
  const shown = await import("../src/packs/finance/layouts.js");
  expect(shown.layouts.filter(c => c.hidden).map(c => c.words.join(" "))).toEqual(["layouts inspect"]);
});

it.each(["PTC", "LANGALPHA"])("inspects the originating layout in a %s job", async prefix => {
  const dir = await mkdtemp(join(tmpdir(), "layout-inspect-"));
  try {
    const id = "8e12689e-7d11-4b4b-b866-5ed93fbb438c";
    for (const name of ["LANGALPHA", "PTC"]) {
      vi.stubEnv(name + "_CHART_VIEWS", undefined);
      vi.stubEnv(name + "_CHART_SNAPSHOT_DIR", undefined);
    }
    vi.stubEnv(prefix + "_CHART_VIEWS", JSON.stringify([{ layout: { id } }, { symbol: "AAPL" }]));
    vi.stubEnv(prefix + "_CHART_SNAPSHOT_DIR", dir);
    const json = vi.fn(async () => ({ png: "data:image/png;base64,iVBORw==", report: "NVDA" }));
    const output = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const inspect = layouts.find(command => command.words[1] === "inspect")!;
    const args = new Args(new Map([["current", true as const]]), new Map());
    await inspect.run({ api: { json } as unknown as Api, args, json: true, argv: [] });
    expect(json).toHaveBeenCalledWith("POST", "/api/v1/users/me/market-layouts/inspect/" + id, { body: {} });
    const [name] = await readdir(dir);
    expect((await readFile(join(dir, name!))).toString("hex")).toBe("89504e47");
    expect(output.mock.calls.flat().join("")).not.toContain("base64");
  } finally {
    await rm(dir, { force: true, recursive: true });
  }
});
