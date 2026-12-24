import { afterEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { CliError, Exit } from "../src/errors.js";
import type { Command, Ctx } from "../src/commands/command.js";
import { computers } from "../src/commands/computers.js";
import { resolveThread, threads } from "../src/commands/threads.js";
import { workspaces } from "../src/commands/workspaces.js";
import type { Api } from "../src/http.js";

/** An api answering each path with its body, or failing with ``error``. */
function api(bodies: Record<string, unknown>): Api {
  return {
    json: vi.fn(async (_method: string, path: string) => {
      const body = bodies[path];
      if (body instanceof Error) throw body;
      return body;
    }),
  } as unknown as Api;
}

async function printed(command: Command, a: Api, json = false, args = new Args(new Map(), new Map())): Promise<string> {
  const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  const ctx: Ctx = { api: a, args, json };
  await command.run(ctx);
  return out.mock.calls.map(([text]) => String(text)).join("");
}

const list = (commands: Command[]) => commands.find((c) => c.words[1] === "list")!;

afterEach(() => {
  vi.restoreAllMocks();
});

describe("threads list", () => {
  it("names the model each thread's latest turn ran on", async () => {
    const rows = [
      { thread_id: "t1", title: "NVDA", current_status: "completed", latest_run_model: "claude-opus-5-5", llm_model: null },
      { thread_id: "t2", title: "New", current_status: "idle", latest_run_model: null, llm_model: "gpt-6" },
    ];
    const text = await printed(list(threads), api({ "/api/v1/threads": { threads: rows } }));
    const [header, first, second] = text.trimEnd().split("\n");
    expect(header).toMatch(/^THREAD_ID\s+TITLE\s+CURRENT_STATUS\s+MODEL\s/);
    expect(first).toContain("claude-opus-5-5");
    // A thread that has not run says nothing ran it, not the model it holds.
    expect(second).not.toContain("gpt-6");
  });

  it("shows each thread by its handle where the server gives one", async () => {
    const rows = [
      { thread_id: "t1", handle: "nvda-margins-4821", title: "NVDA" },
      { thread_id: "t2", handle: null, title: "New" },
    ];
    const [header, first, second] = (await printed(list(threads), api({ "/api/v1/threads": { threads: rows } })))
      .trimEnd()
      .split("\n");
    expect(header).toMatch(/^HANDLE\s+TITLE/);
    expect(first).toMatch(/^nvda-margins-4821\s/);
    expect(second).toMatch(/^t2\s/);
  });

  it("prints the server's rows as they are under --json", async () => {
    const rows = [{ thread_id: "t1", latest_run_model: "claude-opus-5-5" }];
    expect(JSON.parse(await printed(list(threads), api({ "/api/v1/threads": { threads: rows } }), true))).toEqual(rows);
  });

  it("says a page is not every thread, and where the next one starts", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const rows = [{ thread_id: "t21" }, { thread_id: "t22" }];
    const a = api({ "/api/v1/threads": { threads: rows, total: 134 } });
    const args = new Args(new Map<string, string | number | true>([["offset", 20], ["limit", 2]]), new Map());

    await printed(list(threads), a, true, args);

    expect(a.json).toHaveBeenCalledWith("GET", "/api/v1/threads", {
      query: { workspace_id: undefined, archived: undefined, limit: 2, offset: 20 },
    });
    expect(err.mock.calls.map(([t]) => String(t)).join("")).toBe(
      "Showing threads 21-22 of 134, newest first; pass --offset 22 for the next ones.\n",
    );
  });

  it("says nothing more once the page reaches the last thread", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    await printed(list(threads), api({ "/api/v1/threads": { threads: [{ thread_id: "t1" }], total: 1 } }));
    expect(err).not.toHaveBeenCalled();
  });
});

describe("workspaces list", () => {
  const rows = [
    { workspace_id: "w1", name: "NVDA", dir_name: "NVDA", computer_id: "c1", computer_name: "Cloud", status: "running" },
    { workspace_id: "w2", name: "Lab", dir_name: "Lab", computer_id: "c2", computer_name: "My Mac", status: "stopped" },
  ];

  it("names each workspace's folder and computer", async () => {
    const text = await printed(list(workspaces), api({ "/api/v1/workspaces": { workspaces: rows } }));
    const [header, first, second] = text.trimEnd().split("\n");
    expect(header).toMatch(/^WORKSPACE_ID\s+NAME\s+FOLDER\s+COMPUTER\s+STATUS$/);
    expect(first).toMatch(/^w1\s+NVDA\s+NVDA\s+Cloud\s+running$/);
    expect(second).toMatch(/^w2\s+Lab\s+Lab\s+My Mac\s+stopped$/);
  });

  it("prints the server's rows as they are under --json", async () => {
    expect(JSON.parse(await printed(list(workspaces), api({ "/api/v1/workspaces": { workspaces: rows } }), true))).toEqual(rows);
  });

  it("lists every page, since a workspace left off reads as one that does not exist", async () => {
    const all = Array.from({ length: 150 }, (_, i) => ({ workspace_id: `w${i}`, name: `W${i}` }));
    const json = vi.fn(async (_m: string, _p: string, opts: { query: { limit: number; offset: number } }) => ({
      workspaces: all.slice(opts.query.offset, opts.query.offset + opts.query.limit),
    }));
    const listed = JSON.parse(await printed(list(workspaces), { json } as unknown as Api, true));
    expect(listed).toHaveLength(150);
    expect(json.mock.calls.map(([, , o]) => o.query.offset)).toEqual([0, 100]);
  });

  it("reads one page of at most --limit", async () => {
    const json = vi.fn(async () => ({ workspaces: rows }));
    await printed(list(workspaces), { json } as unknown as Api, true, new Args(new Map([["limit", 2]]), new Map()));
    expect(json).toHaveBeenCalledTimes(1);
    expect(json.mock.calls[0]).toEqual(["GET", "/api/v1/workspaces", { query: { include_home: undefined, limit: 2 } }]);
  });
});

describe("threads output", () => {
  const output = threads.find((c) => c.words[1] === "output")!;
  const path = "/api/v1/threads/t-1/transcript";
  const read = (a: Api, flags: Record<string, string | number | true>) =>
    printed(output, a, false, new Args(new Map(Object.entries(flags)), new Map([["id", "t-1"]])));

  it("uses the transcript numbers verbatim and can discover them without reading messages", async () => {
    const a = api({ [path]: { text: "Turn 2" } });
    expect(await read(a, { "list-turns": true })).toContain("Turn 2");
    expect(a.json).toHaveBeenCalledWith("GET", path, { query: { list_turns: true } });
    await read(a, { "from-turn": 2, "to-turn": 4, through: "v1" });
    expect(a.json).toHaveBeenCalledWith("GET", path, { query: { from_turn: 2, to_turn: 4, through: "v1" } });
  });

  it("resolves a handle before reading numbered turns", async () => {
    const handle = "quarterly-results-4821";
    const a = api({ [`/api/v1/threads/by-handle/${handle}`]: { thread_id: "t-1" }, [path]: { text: "Turn 3" } });
    const args = new Args(new Map([["from-turn", 3]]), new Map([["id", handle]]));
    expect(await printed(output, a, false, args)).toContain("Turn 3");
    expect(a.json).toHaveBeenCalledWith("GET", path, { query: { from_turn: 3 } });
  });

  it("rejects invalid and ambiguous ranges before reading", async () => {
    const a = api({});
    await expect(read(a, { "from-turn": 0 })).rejects.toThrow();
    await expect(read(a, { "from-turn": 3, "to-turn": 2 })).rejects.toThrow();
    await expect(read(a, { "to-turn": 3, turns: 2 })).rejects.toThrow();
    expect(a.json).not.toHaveBeenCalled();
  });

  it("keeps recent-answer polling on the original endpoint", async () => {
    const a = api({ "/api/v1/threads/t-1/output": { text: "latest", status: "completed" } });
    expect(await read(a, { turns: 2 })).toContain("latest");
    expect(a.json).toHaveBeenCalledWith("GET", "/api/v1/threads/t-1/output", { query: { turns: 2 } });
  });
});

describe("threads cancel", () => {
  const cancel = threads.find((c) => c.words[1] === "cancel")!;

  it("stops only the run --run names, so a later turn is never ended by it", async () => {
    const json = vi.fn(async () => ({ cancelled: true }));
    const args = new Args(new Map([["run", "r-1"]]), new Map([["id", "t-1"]]));
    await printed(cancel, { json } as unknown as Api, true, args);
    expect(json).toHaveBeenCalledWith("POST", "/api/v1/threads/t-1/cancel", { query: { run_id: "r-1" } });
  });

  it("refuses an empty --run, which the server would read as none and stop whatever runs", async () => {
    const json = vi.fn(async () => ({ cancelled: true }));
    const args = new Args(new Map([["run", ""]]), new Map([["id", "t-1"]]));
    await expect(printed(cancel, { json } as unknown as Api, false, args)).rejects.toMatchObject({ code: Exit.usage });
    expect(json).not.toHaveBeenCalled();
  });

  it("says a stop found nothing to stop in the server's words, with no report promised", async () => {
    const json = vi.fn(async () => ({
      cancelled: false, state: "already_finished", message: "Run already finished; nothing to cancel.",
    }));
    const args = new Args(new Map([["run", "r-1"]]), new Map([["id", "t-1"]]));
    const out = await printed(cancel, { json } as unknown as Api, false, args);
    expect(out).toContain("Run already finished; nothing to cancel.");
    expect(out).not.toContain("Cancel requested");
  });
});

describe("computers list", () => {
  const ssh = (extra: Record<string, unknown>) => ({ host: "h", tunnel: true, tunnel_connected: null, ...extra });
  const rows = [
    { computer_id: "c1", name: "Cloud", kind: "daytona", status: "running", resource_tier: "standard", ssh: null },
    { computer_id: "c2", name: "Mac", kind: "ssh", status: "stopped", resource_tier: "-", ssh: ssh({ health: { reason: "asleep", since: "2026-12-12T09:30:45Z" } }) },
    { computer_id: "c3", name: "Box", kind: "ssh", status: "stopped", resource_tier: "-", ssh: ssh({ health: { reason: "weird" }, tunnel_connected: false }) },
    { computer_id: "c4", name: "Up", kind: "ssh", status: "running", resource_tier: "-", ssh: ssh({ tunnel_connected: true }) },
    { computer_id: "c5", name: "Down", kind: "ssh", status: "running", resource_tier: "-", ssh: ssh({ tunnel_connected: false }) },
    { computer_id: "c6", name: "Moved", kind: "ssh", status: "stopped", resource_tier: "-", ssh: ssh({ paired_elsewhere: true, tunnel_connected: false }) },
    { computer_id: "c7", name: "Direct", kind: "ssh", status: "running", resource_tier: "-", ssh: ssh({ tunnel: false, tunnel_connected: null, health: { reason: "connected" } }) },
    { computer_id: "c8", name: "Unknown", kind: "ssh", status: "running", resource_tier: "-", ssh: ssh({}) },
    { computer_id: "c9", name: "Booting", kind: "ssh", status: "starting", resource_tier: "-", ssh: ssh({ health: { reason: "asleep", since: "2026-12-12T09:30:45Z" }, tunnel_connected: false }) },
    { computer_id: "c10", name: "Healthy", kind: "ssh", status: "running", resource_tier: "-", ssh: ssh({ health: { reason: "connected", since: "2026-12-12T09:30:45Z" }, tunnel_connected: true }) },
    { computer_id: "c11", name: "MovedWhy", kind: "ssh", status: "stopped", resource_tier: "-", ssh: ssh({ paired_elsewhere: true, health: { reason: "silent", since: "2026-12-12T09:30:45Z" } }) },
  ];
  it("adds a connection column for tunneled ssh machines only", async () => {
    const text = await printed(list(computers), api({ "/api/v1/computers": { computers: rows } }));
    const lines = text.trimEnd().split("\n").map((l) => l.trimEnd());
    expect(lines[0]).toMatch(/RESOURCE_TIER\s+CONNECTION$/);
    const col = lines[0]!.indexOf("CONNECTION");
    const cells = lines.slice(1).map((l) => l.slice(col));
    expect(cells).toEqual(["", "asleep since 2026-12-12 09:30Z", "weird", "connected", "disconnected", "paired elsewhere", "", "", "disconnected", "connected", "paired elsewhere"]);
  });

  it("leaves --json rows whole", async () => {
    const text = await printed(list(computers), api({ "/api/v1/computers": { computers: rows } }), true);
    expect(JSON.parse(text)).toEqual(rows);
  });
});

describe("resolveThread", () => {
  const id = "0f8fad5b-d9cb-469f-a165-70867728950e";

  it("takes an id as given and asks the server only for a handle", async () => {
    const a = api({ "/api/v1/threads/by-handle/NVDA-Margins-4821": { thread_id: id } });
    expect(await resolveThread(a, id)).toBe(id);
    expect(await resolveThread(a, "results")).toBe("results");
    expect(a.json).not.toHaveBeenCalled();
    expect(await resolveThread(a, " NVDA-Margins-4821 ")).toBe(id);
  });

  it("refuses a handle that names nothing with the fix", async () => {
    const a = api({ "/api/v1/threads/by-handle/ghost-thread-9999": new CliError("Thread not found", Exit.notFound, { status: 404 }) });
    await expect(resolveThread(a, "ghost-thread-9999")).rejects.toMatchObject({
      message: expect.stringMatching(/^No thread has the handle "ghost-thread-9999"; `\S+ threads list` shows each thread's handle\.$/),
      code: Exit.notFound,
    });
  });
});
