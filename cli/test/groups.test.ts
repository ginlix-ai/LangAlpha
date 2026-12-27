import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from "vitest";
import { Args } from "../src/args.js";
import { bind, type Ctx, parseFor } from "../src/commands/command.js";
import { groups } from "../src/commands/groups.js";
import { CliError } from "../src/errors.js";
import type { Api } from "../src/http.js";

const find = (words: string) => groups.find((c) => c.words.join(" ") === words)!;

function ctx(api: Partial<Api>, ops: [string, string][] = [], flags: [string, string | number | true][] = [], json = false): Ctx {
  return { api: api as Api, args: new Args(new Map(flags), new Map(ops)), json };
}

let out: MockInstance<typeof process.stdout.write>;
let dir: string;
let cwd: string;
const printed = () => out.mock.calls.map((c) => String(c[0])).join("");

beforeEach(() => {
  out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  cwd = process.cwd();
  dir = mkdtempSync(join(tmpdir(), "la-groups-"));
  process.chdir(dir);
});
afterEach(() => {
  process.chdir(cwd);
  rmSync(dir, { recursive: true, force: true });
  vi.restoreAllMocks();
});

describe("groups list", () => {
  it("prints the text, or the whole body under --json", async () => {
    const body = { text: "ada-bots  Ada's group", chats: [{ handle: "ada-bots" }] };
    const json = vi.fn(async () => body as never);
    await find("groups list").run(ctx({ json }));
    expect(json).toHaveBeenCalledWith("GET", "/api/v1/group-chats");
    expect(printed()).toBe("ada-bots  Ada's group\n");
    out.mockClear();
    await find("groups list").run(ctx({ json }, [], [], true));
    expect(JSON.parse(printed())).toEqual(body);
  });
});

describe("groups read", () => {
  const body = { text: "#41 hi", matched: 1, shown: 1, messages: [] };
  const read = async (ops: [string, string][], flags: [string, string | number | true][], asJson = false) => {
    const json = vi.fn(async (..._a: unknown[]) => body as never);
    await find("groups read").run(ctx({ json }, ops, flags, asJson));
    return json;
  };

  it("sends nothing it was not given", async () => {
    const json = await read([], []);
    const query = (json.mock.calls[0]![2] as { query: Record<string, unknown> }).query;
    expect(Object.values(query).every((v) => v === undefined)).toBe(true);
    expect(json.mock.calls[0]!.slice(0, 2)).toEqual(["GET", "/api/v1/group-chats/messages"]);
    expect(printed()).toBe("#41 hi\n");
  });

  it("sends each option as a query parameter", async () => {
    const json = await read(
      [["chat", "group:ada-bots#41"]],
      [["from", "me"], ["grep", "a|b"], ["context", 2], ["since", "2h"], ["until", "today"], ["after", "3"], ["before", "9"], ["around", "5"], ["files", true], ["limit", 10]],
    );
    expect((json.mock.calls[0]![2] as { query: unknown }).query).toEqual({
      chat: "group:ada-bots#41", from: "me", grep: "a|b", context: 2, since: "2h", until: "today",
      after: "3", before: "9", around: "5", files: true, limit: 10,
    });
  });

  it("reads #41 as 41 for the number options", async () => {
    const json = await read([], [["after", "#41"], ["around", " #7"]]);
    expect((json.mock.calls[0]![2] as { query: unknown }).query).toMatchObject({ after: "41", around: "7" });
  });

  it("prints the whole body under --json", async () => {
    await read([], [], true);
    expect(JSON.parse(printed())).toEqual(body);
  });
});

describe("groups members", () => {
  it("asks for the chat as typed and prints the text, or the whole body under --json", async () => {
    const body = {
      text: "People: 1\n  Bo Bell (e950ac): your user\nBots: 1\n  Ada (@ada): you, added to this chat",
      people: [{ label: "Bo Bell (e950ac)", manager: false, your_user: true, posted: false }],
      people_count: 1,
      complete: true,
      bots: [{ label: "Ada (@ada)", handle: "ada", you: true, place: "chat", kind: "person" }],
    };
    const json = vi.fn(async (..._a: unknown[]) => body as never);
    await find("groups members").run(ctx({ json }, [["chat", "group:ada-bots"]]));
    expect(json).toHaveBeenCalledWith("GET", "/api/v1/group-chats/members", { query: { chat: "group:ada-bots" } });
    expect(printed()).toBe(`${body.text}\n`);
    out.mockClear();
    await find("groups members").run(ctx({ json }, [["chat", "ada-bots"]], [], true));
    expect(JSON.parse(printed())).toEqual(body);
  });

  it("needs a chat", () => {
    const c = find("groups members");
    expect(() => bind(c, parseFor(c, []))).toThrow(CliError);
  });
});

describe("groups read --grep -i", () => {
  const bound = (...argv: string[]) => {
    const c = find("groups read");
    const args = bind(c, parseFor(c, argv));
    return [args.opt("chat"), args.str("grep")];
  };

  it("takes grep's own habit, with or without a chat, before or after it", () => {
    expect(bound("group:a-1", "--grep", "-i", "micron")).toEqual(["group:a-1", "micron"]);
    expect(bound("a-1", "--grep", "-i", "micron")).toEqual(["a-1", "micron"]);
    expect(bound("--grep", "-i", "micron", "group:a-1")).toEqual(["group:a-1", "micron"]);
    expect(bound("--grep", "-i", "micron")).toEqual([undefined, "micron"]);
    expect(bound("a-1", "--grep", "micron")).toEqual(["a-1", "micron"]);
  });

  it("keeps a message's id whole, its #number included", () => {
    expect(bound("group:a-1#41", "--grep", "-i", "micron")).toEqual(["group:a-1#41", "micron"]);
    expect(bound("--grep", "-i", "micron", "group:a-1#41")).toEqual(["group:a-1#41", "micron"]);
  });
});

describe("groups get", () => {
  const files = [
    { file_id: "f1", name: "a.pdf", size: 3, path: "docs/a.pdf" },
    { file_id: "f2", name: "b.txt", size: 2, path: "b.txt" },
  ];
  const content: Record<string, string> = { f1: "abc", f2: "hi", f3: "xyz" };
  function api(listing = files, failing: string[] = []) {
    const json = vi.fn(async (..._a: unknown[]) => ({ files: listing }) as never);
    const bytes = vi.fn(async (_m: string, path: string) => {
      const id = path.split("/").at(-2)!;
      if (failing.includes(id)) throw new CliError("HTTP 500", 1);
      return new TextEncoder().encode(content[id] ?? "");
    });
    return { json, bytes } as unknown as Api & { json: typeof json; bytes: typeof bytes };
  }
  const get = (a: Api, flags: [string, string][] = [], asJson = false) =>
    find("groups get").run(ctx(a, [["message", "ada-bots#41"]], flags, asJson));

  it("writes each file at the path the server gives, making folders, and prints where it is", async () => {
    const a = api();
    await get(a);
    expect(a.json).toHaveBeenCalledWith("GET", "/api/v1/group-chats/files", { query: { message: "ada-bots#41" } });
    expect(readFileSync("docs/a.pdf", "utf8")).toBe("abc");
    expect(readFileSync("b.txt", "utf8")).toBe("hi");
    expect(printed()).toBe(`a.pdf: ${resolve("docs/a.pdf")}\nb.txt: ${resolve("b.txt")}\n`);
    expect(readdirSync(".").filter((n) => n.endsWith(".la-part"))).toEqual([]);
  });

  it("puts every file in --to under its own name, and prints [{name, path, size}] under --json", async () => {
    await get(api(), [["to", "got"]], true);
    expect(readFileSync("got/a.pdf", "utf8")).toBe("abc");
    expect(JSON.parse(printed())).toEqual([
      { name: "a.pdf", path: resolve("got/a.pdf"), size: 3 },
      { name: "b.txt", path: resolve("got/b.txt"), size: 2 },
    ]);
  });

  it("skips a file already there at the same size, and fetches one of another size", async () => {
    mkdirSync("docs");
    writeFileSync("docs/a.pdf", "old");
    writeFileSync("b.txt", "longer");
    const a = api();
    await get(a);
    expect(a.bytes).toHaveBeenCalledTimes(1);
    expect(readFileSync("docs/a.pdf", "utf8")).toBe("old");
    expect(readFileSync("b.txt", "utf8")).toBe("hi");
    expect(printed()).toContain(`a.pdf: ${resolve("docs/a.pdf")}`);
  });

  it("fetches into --to whatever is there: a name there is not this file", async () => {
    mkdirSync("got");
    writeFileSync("got/a.pdf", "old");
    const a = api();
    await get(a, [["to", "got"]]);
    expect(a.bytes).toHaveBeenCalledTimes(2);
    expect(readFileSync("got/a.pdf", "utf8")).toBe("abc");
  });

  it("keeps two files of one name apart in --to, the second under its path's name", async () => {
    const twins = [
      { file_id: "f1", name: "report.csv", size: 3, path: "work/uploads/report_aaa.csv" },
      { file_id: "f3", name: "report.csv", size: 3, path: "work/uploads/report_bbb.csv" },
    ];
    await get(api(twins), [["to", "got"]]);
    expect(readFileSync("got/report.csv", "utf8")).toBe("abc");
    expect(readFileSync("got/report_bbb.csv", "utf8")).toBe("xyz");
    expect(printed()).toBe(`report.csv: ${resolve("got/report.csv")}\nreport.csv: ${resolve("got/report_bbb.csv")}\n`);
  });

  it("keeps a second file apart from one already called what its path is", async () => {
    const three = [
      { file_id: "f1", name: "report_bbb.csv", size: 3, path: "work/uploads/report_bbb_ccc.csv" },
      { file_id: "f2", name: "report.csv", size: 2, path: "work/uploads/report_aaa.csv" },
      { file_id: "f3", name: "report.csv", size: 3, path: "work/uploads/report_bbb.csv" },
    ];
    await get(api(three), [["to", "got"]]);
    expect(readFileSync("got/report_bbb.csv", "utf8")).toBe("abc");
    expect(readFileSync("got/report.csv", "utf8")).toBe("hi");
    expect(readFileSync("got/report_bbb-2.csv", "utf8")).toBe("xyz");
    expect(printed()).toBe(
      `report_bbb.csv: ${resolve("got/report_bbb.csv")}\nreport.csv: ${resolve("got/report.csv")}\nreport.csv: ${resolve("got/report_bbb-2.csv")}\n`,
    );
  });

  it("keeps two names apart that differ only in case", async () => {
    const pair = [
      { file_id: "f1", name: "Notes.txt", size: 3, path: "work/uploads/Notes_aaa.txt" },
      { file_id: "f3", name: "notes.txt", size: 3, path: "work/uploads/notes_bbb.txt" },
    ];
    await get(api(pair), [["to", "got"]]);
    expect(readFileSync("got/Notes.txt", "utf8")).toBe("abc");
    expect(readFileSync("got/notes_bbb.txt", "utf8")).toBe("xyz");
  });

  it("prints a server-sent name with no control character in it", async () => {
    const named = [{ file_id: "f1", name: "a\u001b]0;owned\u0007\u202e.pdf", size: 3, path: "a.pdf" }];
    await get(api(named));
    expect(printed()).toBe(`a]0;owned.pdf: ${resolve("a.pdf")}\n`);
  });

  it("says plainly when the message has no files", async () => {
    await get(api([]));
    expect(printed()).toBe("ada-bots#41 has no files\n");
  });

  it("never lets a server-sent name or path leave the folder", async () => {
    const evil = [
      { file_id: "f1", name: "x", size: 3, path: "../escape.txt" },
      { file_id: "f2", name: "y", size: 2, path: "/tmp/la-abs.txt" },
      { file_id: "f3", name: "../../up.txt", size: 3, path: "ok/up.txt" },
    ];
    await expect(get(api(evil))).rejects.toThrow(/Could not download: x .*; y /);
    expect(existsSync(join(dir, "..", "escape.txt"))).toBe(false);
    expect(existsSync("/tmp/la-abs.txt")).toBe(false);
    expect(readFileSync("ok/up.txt", "utf8")).toBe("xyz");
    await get(api([evil[2]!]), [["to", "dl"]]);
    expect(readFileSync("dl/up.txt", "utf8")).toBe("xyz");
    expect(existsSync(join(dir, "..", "up.txt"))).toBe(false);
  });

  it("refuses a path through a link that leads out", async () => {
    const outside = mkdtempSync(join(tmpdir(), "la-outside-"));
    try {
      symlinkSync(outside, "link");
      const a = api([{ file_id: "f1", name: "a", size: 3, path: "link/a.txt" }]);
      await expect(get(a)).rejects.toThrow(/through a link/);
      expect(readdirSync(outside)).toEqual([]);
    } finally {
      rmSync(outside, { recursive: true, force: true });
    }
  });

  it("tries the other files after a failure, names it, and leaves no partial file", async () => {
    await expect(get(api(files, ["f1"]))).rejects.toThrow(/Could not download: a\.pdf/);
    expect(readFileSync("b.txt", "utf8")).toBe("hi");
    expect(existsSync("docs/a.pdf")).toBe(false);
    expect(printed()).toBe(`b.txt: ${resolve("b.txt")}\n`);
  });

  it("leaves no temporary file when the write itself fails", async () => {
    mkdirSync("docs");
    mkdirSync("docs/a.pdf"); // a folder in the file's place: the rename fails
    await expect(get(api([files[0]!]))).rejects.toThrow(/a\.pdf/);
    expect(readdirSync("docs")).toEqual(["a.pdf"]);
  });
});
