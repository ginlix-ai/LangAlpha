import { afterEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Ctx } from "../src/commands/command.js";
import { dashboard } from "../src/commands/dashboard.js";
import type { Api } from "../src/http.js";

const WS = "a660b273-5208-54ed-b34e-1283e7e10091";

async function check(ops: [string, string][], verdict: object) {
  const json = vi.fn(async (..._a: unknown[]) => ({ tools: [{ server: "firecrawl", tool: "firecrawl_search", label: "Firecrawl", reason: null, credits: null, ...verdict }] }) as never);
  const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  await dashboard[0]!.run({ api: { json } as Partial<Api> as Api, args: new Args(new Map([["workspace", WS]]), new Map(ops)), json: false } as unknown as Ctx<"workspace", "server/tool", "arguments">);
  return { json, said: out.mock.calls.map((c) => String(c[0])).join("") };
}
afterEach(() => vi.restoreAllMocks());

describe("dashboard check", () => {
  it("prices the call it is given", async () => {
    const { json, said } = await check([["server/tool", "firecrawl/firecrawl_search"], ["arguments", '{"query":"q"}']], { access: "paid", credits: 8 });
    expect(json).toHaveBeenCalledWith("POST", `/api/v1/workspaces/${WS}/mcp/page-reads/tools`, {
      body: { tools: [{ server: "firecrawl", tool: "firecrawl_search", arguments: { query: "q" } }] },
    });
    expect(said).toContain("This call costs up to 8 credits");
  });

  it("says where the price is when only the vendor's catalog has it", async () => {
    const read: [string, string] = ["server/tool", "firecrawl/alexandria_library_read"];
    expect((await check([read, ["arguments", '{"calls":[]}']], { access: "paid" })).said).toContain("alexandria_library_search shows");
    vi.restoreAllMocks();
    expect((await check([read], { access: "paid" })).said).toContain("Pass the call's arguments");
  });

  it("says how a page reads it, so a panel is not put back on a schedule", async () => {
    expect((await check([["server/tool", "docs/find"]], { access: "read", label: "Docs" })).said).toContain("through la.mcp, with no automation, once the user allows Docs.");
  });

  it("never writes a price below what it may cost", async () => {
    const { said } = await check([["server/tool", "a/b"], ["arguments", "{}"]], { access: "paid", credits: 1.234 });
    expect(said).toContain("up to 1.24 credits");
  });

  it("takes a tool whose own name holds a slash", async () => {
    const { json } = await check([["server/tool", "docs/folder/read"]], { access: "read" });
    expect(json.mock.calls[0]![2]).toEqual({ body: { tools: [{ server: "docs", tool: "folder/read" }] } });
  });

  it("says why a page may not call it", async () => {
    const { said } = await check([["server/tool", "firecrawl/firecrawl_crawl"]], { access: "refused", reason: "it is not one a page may call" });
    expect(said).toContain("a page may not call it: it is not one a page may call.");
  });

  it("refuses arguments that are no object", async () => {
    await expect(check([["server/tool", "a/b"], ["arguments", "[1]"]], {})).rejects.toThrow("JSON object");
  });
});
