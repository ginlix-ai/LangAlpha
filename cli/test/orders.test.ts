import { afterEach, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Api } from "../src/http.js";
import { orders } from "../src/packs/finance/orders.js";

afterEach(() => {
  vi.restoreAllMocks();
});

const [list, show] = orders;

const order = {
  order_id: "o-1",
  proposed_at: "2026-12-31T18:27:00Z",
  summary: "sell 80 AAPL, limit $232.00, at moomoo",
  status: "filled",
  filled: "80 at 232.1",
  mode: "live",
  approval: "the user approved it",
  reason: "Trim before earnings.",
  files: [{ name: "Apple preview.md", version: "memo v3", path: ".agents/drive/personal/Apple preview.md" }],
  plan: { plan_id: "p-1", name: "Build Apple", reason: "Services growth.", edited: true, files: [] },
  changes: [
    {
      at: "2027-01-01T00:22:00Z", action: "replace", terms: "80 at 235", reason: "A stronger price.",
      files: [{ name: "levels.md", version: "saved 2027-01-01 00:20 UTC", path: "notes/levels.md", workspace_id: "w-1" }],
    },
    { at: "2027-01-02T00:22:00Z", action: "cancel", terms: "", reason: null, files: [] },
  ],
};

async function printed(cmd: typeof list, answer: unknown, flags: [string, string | number][] = [], ops: [string, string][] = []) {
  const json = vi.fn(async () => answer);
  const output = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  await cmd!.run({ api: { json } as unknown as Api, args: new Args(new Map(flags), new Map(ops)), json: false });
  return { json, text: output.mock.calls.flat().join("") };
}

it("lists each order with why, its plan, its files' versions and what changed since", async () => {
  const { json, text } = await printed(list, { items: [order], next_cursor: "abc" }, [["symbol", "AAPL"], ["limit", 1]]);
  expect(json).toHaveBeenCalledWith("GET", "/api/v1/users/me/past-orders", {
    query: { symbol: "AAPL", limit: 1, cursor: undefined },
  });
  expect(text).toBe(
    "o-1 2026-12-31 live sell 80 AAPL, limit $232.00, at moomoo: filled, filled 80 at 232.1\n" +
    "  reason: Trim before earnings.\n  plan: Build Apple\n  files: Apple preview.md (memo v3)\n" +
    "  then: 2027-01-01 replace 80 at 235: A stronger price.\n  then: 2027-01-02 cancel\n",
  );
});

it("reads on past a page for a longer limit, and says when more remain", async () => {
  const warned = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
  const { json } = await printed(list, { items: Array(100).fill(order), next_cursor: "abc" }, [["limit", 150]]);
  expect(json.mock.calls.map((call) => (call as unknown[])[2])).toEqual([
    { query: { symbol: undefined, limit: 100, cursor: undefined } },
    { query: { symbol: undefined, limit: 50, cursor: "abc" } },
  ]);
  expect(warned).toHaveBeenCalledWith("More orders remain; pass --limit to see more.\n");
});

it("says there are none", async () => {
  expect((await printed(list, { items: [] })).text).toBe("(none)\n");
});

it("names the plan that let it out, and a change's own", async () => {
  const plan = { plan_id: "p-2", name: "Ladder", reason: "Scale out.", edited: false, files: [] };
  const { text } = await printed(show, {
    ...order, approval: "sent under a trading plan", sent_under: "Ladder",
    changes: [{ ...order.changes[0]!, files: [], plan, sent_under: "Trim" }],
  }, [], [["id", "o-1"]]);
  expect(text).toContain("approval: sent under a trading plan, Ladder\n");
  expect(text).toContain("replace 80 at 235, sent under Trim: A stronger price.\nplan: Ladder (plan_id p-2)\n  Scale out.\n");
});

it("shows one with how it was approved, where its files were and its plan's thesis", async () => {
  const { text } = await printed(show, order, [], [["id", "o-1"]]);
  expect(text).toContain("approval: the user approved it\n");
  expect(text).toContain("  Apple preview.md (memo v3), from .agents/drive/personal/Apple preview.md\n");
  expect(text).toContain("plan: Build Apple (plan_id p-1)\n  Services growth.\n");
  expect(text).toContain("  (written before the user changed the plan's limits)\n");
  expect(text).toContain(
    "2027-01-01 replace 80 at 235: A stronger price.\n" +
    "  levels.md (saved 2027-01-01 00:20 UTC), from notes/levels.md in workspace w-1\n2027-01-02 cancel\n",
  );
});
