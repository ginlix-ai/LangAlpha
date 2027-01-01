import { afterEach, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Api } from "../src/http.js";
import { tradingPlans } from "../src/packs/finance/tradingPlans.js";

afterEach(() => {
  vi.restoreAllMocks();
});

const [list] = tradingPlans;

async function printed(items: unknown[], flags: [string, true][] = [], show?: string): Promise<string> {
  const json = vi.fn(async () => ({ items }));
  const output = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  await list!.run({ api: { json } as unknown as Api, args: new Args(new Map(flags), new Map()), json: false });
  expect(json).toHaveBeenCalledWith("GET", "/api/v1/users/me/trading-plans", { query: { show } });
  return output.mock.calls.flat().join("");
}

it("prints a plan a line, with where it stands, its id and what is left", async () => {
  const plan = { plan_id: "p-1", name: "Build Apple", status: "active", expired: false, summary: "live buy AAPL (equity); 75 of 100 units left" };
  expect(await printed([plan, { ...plan, name: "Old", expired: true }])).toBe(
    "Build Apple (active, plan_id p-1): live buy AAPL (equity); 75 of 100 units left\n" +
    "Old (expired, plan_id p-1): live buy AAPL (equity); 75 of 100 units left\n",
  );
});

it("adds the ones that ended with --all", async () => {
  const plan = { plan_id: "p-1", name: "Old", status: "stopped", expired: false, summary: "live buy AAPL (equity)" };
  expect(await printed([plan], [["all", true]], "all")).toBe("Old (stopped, plan_id p-1): live buy AAPL (equity)\n");
});

it("says there are none", async () => {
  expect(await printed([])).toBe("(none)\n");
});
