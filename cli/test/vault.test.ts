import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync as rm, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve as abs } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Ctx } from "../src/commands/command.js";
import { vault } from "../src/commands/vault.js";
import { CliError, Exit } from "../src/errors.js";

// A name taken between the move aside and the put-back, which no test can
// time from outside: the put-back's hard link fails as it then would.
const fsFault = vi.hoisted(() => ({ linkFails: false }));
vi.mock("node:fs", async (importOriginal) => {
  const fs = await importOriginal<typeof import("node:fs")>();
  return {
    ...fs,
    linkSync: (...args: Parameters<typeof fs.linkSync>) => {
      if (fsFault.linkFails) throw Object.assign(new Error("EEXIST"), { code: "EEXIST" });
      return fs.linkSync(...args);
    },
  };
});
import type { Api } from "../src/http.js";

const answering = (answer: unknown) => vi.fn(async (..._a: unknown[]) => answer as never);
const find = (words: string) => vault.find((c) => c.words.join(" ") === words)!;

function ctx(api: Partial<Api>, ops: [string, string][] = [], flags: [string, string][] = [], json = false): Ctx {
  return { api: api as Api, args: new Args(new Map(flags), new Map(ops)), json };
}

const declined = (what = "this") =>
  new CliError(`The user declined ${what} in the app; nothing was done`, Exit.auth, {
    status: 403,
    reason: "approval_rejected",
  });

afterEach(() => vi.restoreAllMocks());

describe("vault list", () => {
  it("prints names and descriptions as a table", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const json = answering({
      secrets: [{ name: "GITHUB_TOKEN", description: "deploy PAT", created_at: "a", updated_at: "2026-12-01" }],
      remaining_slots: 49,
    });
    await find("vault list").run(ctx({ json }));
    expect(json).toHaveBeenCalledWith("GET", "/api/v1/cli/vault/secrets");
    const text = String(out.mock.calls[0]![0]);
    expect(text).toContain("NAME");
    expect(text).toMatch(/GITHUB_TOKEN\s+deploy PAT\s+2026-12-01/);
  });

  it("prints the response under --json", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const answer = { secrets: [], remaining_slots: 50 };
    await find("vault list").run(ctx({ json: answering(answer) }, [], [], true));
    expect(JSON.parse(String(out.mock.calls[0]![0]))).toEqual(answer);
  });
});

describe("vault request", () => {
  it("posts the description and reason and says how to read the value", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const json = answering({ name: "GITHUB_TOKEN" });
    await find("vault request").run(
      ctx({ json }, [["name", "GITHUB_TOKEN"]], [["description", "deploy PAT"], ["reason", "push the tag"]]),
    );
    expect(json).toHaveBeenCalledWith("POST", "/api/v1/cli/vault/secrets/GITHUB_TOKEN/request", {
      body: { description: "deploy PAT", reason: "push the tag" },
    });
    expect(String(out.mock.calls[0]![0])).toBe(
      'Saved GITHUB_TOKEN. Read it in code with vault.get("GITHUB_TOKEN"), or use ${vault:GITHUB_TOKEN} in an MCP server\'s config.\n',
    );
  });

  it("sends empty strings when no flags are given", async () => {
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const json = answering({ name: "K" });
    await find("vault request").run(ctx({ json }, [["name", "K"]]));
    expect(json.mock.calls[0]![2]).toEqual({ body: { description: "", reason: "" } });
  });

  it("shows the server's words when the user declines, with the auth exit", async () => {
    const json = vi.fn(async () => {
      throw declined("entering GITHUB_TOKEN");
    });
    const err = (await find("vault request").run(ctx({ json }, [["name", "GITHUB_TOKEN"]])).catch((e: unknown) => e)) as CliError;
    expect(err.message).toBe("The user declined entering GITHUB_TOKEN in the app; nothing was done");
    expect(err.code).toBe(Exit.auth);
    expect(err.reason).toBe("approval_rejected");
  });

  it("passes other failures through untouched", async () => {
    const boom = new CliError("full", Exit.conflict, { status: 409, reason: "secret_limit" });
    const json = vi.fn(async () => {
      throw boom;
    });
    expect(await find("vault request").run(ctx({ json }, [["name", "K"]])).catch((e: unknown) => e)).toBe(boom);
  });
});

describe("vault delete", () => {
  it("deletes by name and confirms", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const call = vi.fn(async () => undefined);
    await find("vault delete").run(ctx({ call }, [["name", "OLD KEY"]]));
    expect(call).toHaveBeenCalledWith("DELETE", "/api/v1/cli/vault/secrets/OLD%20KEY");
    expect(String(out.mock.calls[0]![0])).toBe("Deleted OLD KEY\n");
  });

  it("shows the server's words when the user declines", async () => {
    const call = vi.fn(async () => {
      throw declined("deleting OLD_KEY");
    });
    const err = (await find("vault delete").run(ctx({ call }, [["name", "OLD_KEY"]])).catch((e: unknown) => e)) as CliError;
    expect(err.message).toBe("The user declined deleting OLD_KEY in the app; nothing was done");
    expect(err.code).toBe(Exit.auth);
  });
});

describe("vault import", () => {
  const dirs: string[] = [];
  const envFile = (text = "A=1\nB=2\n") => {
    const dir = mkdtempSync(join(tmpdir(), "la-vault-"));
    dirs.push(dir);
    const file = join(dir, ".env");
    writeFileSync(file, text);
    return file;
  };
  afterEach(() => {
    for (const d of dirs.splice(0)) rm(d, { recursive: true, force: true });
  });
  const run = (api: Partial<Api>, file: string, flags: [string, string][] = [], json = false) =>
    find("vault import").run(ctx(api, [["file", file]], flags, json));

  it("posts the file's text with the narrowing flags, its absolute path and the reason", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const json = answering({ created: ["A", "B"], skipped: [{ name: "C", reason: "no_value" }] });

    await run({ json }, file, [["only", "A, B"], ["skip", "C"], ["reason", "deploy"]]);

    expect(json).toHaveBeenCalledWith("POST", "/api/v1/cli/vault/import", {
      body: { content: "A=1\nB=2\n", only: ["A", "B"], skip: ["C"], source: abs(file), reason: "deploy" },
    });
    const text = String(out.mock.calls[0]![0]);
    expect(text).toContain("Imported 2 from");
    expect(text).toContain("A, B.");
    expect(text).toContain("Skipped: C (no value).");
    expect(text).not.toContain("already_saved");
    expect(text).not.toContain("never replaces");
    expect(text).toContain("still holds the values");
    expect(existsSync(file)).toBe(true);
  });

  it("deletes the file under --remove when nothing was skipped", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    await run({ json: answering({ created: ["A", "B"], skipped: [] }) }, file, [["remove", ""]]);
    expect(existsSync(file)).toBe(false);
    expect(readdirSync(dirname(file)).filter((f) => f.includes(".la-import-"))).toEqual([]);
    expect(String(out.mock.calls[0]![0])).toContain(`Deleted ${file}.`);
  });

  it("keeps the file under --remove when a variable was skipped", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const answer = { created: ["A"], skipped: [{ name: "B", reason: "invalid_name" }] };
    await run({ json: answering(answer) }, file, [["remove", ""]], true);
    expect(existsSync(file)).toBe(true);
    expect(JSON.parse(String(out.mock.calls[0]![0]))).toEqual({ ...answer, removed: false });
  });

  it("keeps the file under --remove when it changed while the import waited", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const json = vi.fn(async () => {
      writeFileSync(file, "A=1\nB=2\nC=3\n"); // edited while the user decides
      return { created: ["A", "B"], skipped: [] } as never;
    });
    await run({ json }, file, [["remove", ""]]);
    expect(existsSync(file)).toBe(true);
    expect(readFileSync(file, "utf8")).toBe("A=1\nB=2\nC=3\n");
    // Put back under its name, with nothing left beside it.
    expect(readdirSync(dirname(file)).filter((f) => f.includes(".la-import-"))).toEqual([]);
    expect(String(out.mock.calls[0]![0])).toContain(`Kept ${file}: it changed while the import waited.`);
  });

  it("keeps a changed file aside under --remove when it can't be put back, and says where", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const json = vi.fn(async () => {
      writeFileSync(file, "A=1\nB=2\nC=3\n");
      return { created: ["A", "B"], skipped: [] } as never;
    });
    fsFault.linkFails = true;
    try {
      await run({ json }, file, [["remove", ""]], true);
    } finally {
      fsFault.linkFails = false;
    }
    const res = JSON.parse(String(out.mock.calls[0]![0]));
    expect(res.removed).toBe(false);
    expect(readFileSync(res.kept_as, "utf8")).toBe("A=1\nB=2\nC=3\n");
    rm(dirname(res.kept_as), { recursive: true });
  });

  it("never lets a later run's kept file replace an earlier one's", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const keptBy = async (edit: string) => {
      const json = vi.fn(async () => {
        writeFileSync(file, edit);
        return { created: ["A", "B"], skipped: [] } as never;
      });
      await run({ json }, file, [["remove", ""]], true);
      return JSON.parse(String(out.mock.calls.at(-1)![0])).kept_as as string;
    };
    fsFault.linkFails = true;
    let first: string, second: string;
    try {
      first = await keptBy("A=1\nB=2\nFIRST=1\n");
      writeFileSync(file, "A=1\nB=2\n"); // what the second run reads and sends
      second = await keptBy("A=1\nB=2\nSECOND=1\n");
    } finally {
      fsFault.linkFails = false;
    }
    expect(first).not.toBe(second);
    expect(readFileSync(first, "utf8")).toBe("A=1\nB=2\nFIRST=1\n");
    expect(readFileSync(second, "utf8")).toBe("A=1\nB=2\nSECOND=1\n");
    for (const kept of [first, second]) rm(dirname(kept), { recursive: true });
  });

  it("reports a file that is gone under --remove as changed, not deleted", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const json = vi.fn(async () => {
      rm(file);
      return { created: ["A", "B"], skipped: [] } as never;
    });
    await run({ json }, file, [["remove", ""]], true);
    expect(JSON.parse(String(out.mock.calls[0]![0])).removed).toBe(false);
  });

  it("lists what was skipped and hints at la vault request for already saved secrets", async () => {
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const file = envFile();
    const answer = {
      created: ["A"],
      skipped: [
        { name: "B", reason: "already_saved" },
        { name: "line 3", reason: "unparsed" },
      ],
    };
    await run({ json: answering(answer) }, file, [["remove", ""]]);
    const text = String(out.mock.calls[0]![0]);
    expect(text).toContain("Skipped: B (already saved), line 3 (unparsed).");
    expect(text).toContain("An import never replaces a saved secret; to change one, langalpha vault request NAME");
    expect(text).toContain(`Kept ${file}: it holds variables that were not imported.`);
    expect(existsSync(file)).toBe(true);
  });

  it("is a usage error before any request when the file is over 256 KiB of characters", async () => {
    const json = answering({});
    const big = envFile("A=" + "x".repeat(256 * 1024));
    const err = (await run({ json }, big).catch((e: unknown) => e)) as CliError;
    expect(err.code).toBe(Exit.usage);
    expect(err.message).toContain("262144");
    expect(json).not.toHaveBeenCalled();

    const exact = envFile("A=" + "x".repeat(256 * 1024 - 2));
    await run({ json: answering({ created: ["A"], skipped: [] }) }, exact).catch(() => {
      throw new Error("a file at the limit is sent");
    });
  });

  it("refuses --remove with --only or --skip before reading or asking", async () => {
    const json = answering({});
    for (const narrow of ["only", "skip"]) {
      const err = (await run({ json }, envFile(), [["remove", ""], [narrow, "A"]]).catch((e: unknown) => e)) as CliError;
      expect(err.code).toBe(Exit.usage);
    }
    expect(json).not.toHaveBeenCalled();
  });

  it("is a usage error when the file can't be read", async () => {
    const json = answering({});
    const err = (await run({ json }, join(tmpdir(), "la-no-such-dir", ".env")).catch((e: unknown) => e)) as CliError;
    expect(err.code).toBe(Exit.usage);
    expect(json).not.toHaveBeenCalled();
  });

  it("shows the server's words when the user declines, and keeps the file", async () => {
    const file = envFile();
    const json = vi.fn(async () => {
      throw declined("importing .env");
    });
    const err = (await run({ json }, file, [["remove", ""]]).catch((e: unknown) => e)) as CliError;
    expect(err.message).toBe("The user declined importing .env in the app; nothing was done");
    expect(err.code).toBe(Exit.auth);
    expect(existsSync(file)).toBe(true);
  });
});
