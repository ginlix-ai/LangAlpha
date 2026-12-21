import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Ctx } from "../src/commands/command.js";
import { message } from "../src/commands/message.js";
import { CliError, Exit } from "../src/errors.js";
import type { Api } from "../src/http.js";

const targets = message.find((c) => c.words.join(" ") === "message targets")!;
const ctx = (api: Partial<Api>, json = false): Ctx => ({ api: api as Api, args: new Args(new Map(), new Map()), json });

let out: MockInstance<typeof process.stdout.write>;
const printed = () => out.mock.calls.map((c) => String(c[0])).join("");

beforeEach(() => {
  out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
});
afterEach(() => vi.restoreAllMocks());

describe("message targets", () => {
  const body = { text: "Here: this conversation", here: null, group_chats: [], apps: [], unavailable: [], settings_url: null };

  it("requests the listing and prints the text, or the whole body under --json", async () => {
    const json = vi.fn(async () => body as never);
    await targets.run(ctx({ json }));
    expect(json).toHaveBeenCalledWith("GET", "/api/v1/message-targets");
    expect(printed()).toBe("Here: this conversation\n");
    out.mockClear();
    await targets.run(ctx({ json }, true));
    expect(JSON.parse(printed())).toEqual(body);
  });

  it("surfaces the server's message", async () => {
    const json = vi.fn(async () => {
      throw new CliError("not available here", Exit.error);
    });
    await expect(targets.run(ctx({ json }))).rejects.toThrow("not available here");
  });
});

describe("message agents", () => {
  const agents = message.find((c) => c.words.join(" ") === "message agents")!;
  const body = { text: "Where message_agent reaches." };

  it("requests the listing and prints the text, or the whole body under --json", async () => {
    const json = vi.fn(async () => body as never);
    await agents.run(ctx({ json }));
    expect(json).toHaveBeenCalledWith("GET", "/api/v1/message-agents", {
      query: { workspace_id: undefined, limit: undefined, offset: undefined },
    });
    expect(printed()).toBe("Where message_agent reaches.\n");
    out.mockClear();
    await agents.run(ctx({ json }, true));
    expect(JSON.parse(printed())).toEqual(body);
  });

  it("passes the page and the workspace, resolved to its id", async () => {
    const ws = "11111111-1111-4111-8111-111111111111";
    const json = vi.fn(async () => body as never);
    const args = new Args(new Map<string, string | number>([["workspace", ws], ["limit", 50], ["offset", 20]]), new Map());
    await agents.run({ api: { json } as unknown as Api, args, json: false });
    expect(json).toHaveBeenLastCalledWith("GET", "/api/v1/message-agents", {
      query: { workspace_id: ws, limit: 50, offset: 20 },
    });
  });
});
