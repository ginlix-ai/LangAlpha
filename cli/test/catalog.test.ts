import { existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { renameSkill } from "../src/commands/catalog.js";
import { CliError, Exit } from "../src/errors.js";
import { fetchMock, json, out, run, tempDir, useDriveHarness } from "./driveHarness.js";

// Bytes go by node:http in the CLI; here they are answered by the same stub as the rest.
vi.mock("../src/rawHttp.js", () => ({
  rawResponse: (url: URL, init: { method: string; headers: Record<string, string>; body?: Uint8Array }) =>
    globalThis.fetch(url, { method: init.method, headers: init.headers, body: init.body as BodyInit | undefined }),
  rawRequest: () => {
    throw new Error("not part of these tests");
  },
}));

useDriveHarness();

const item = (name: string, over = {}) => ({
  item_id: `id-${name}`, kind: "skill", name, description: `${name} skill`, live_version: 2, draft_version: null, last_version: 2,
  audience: { org: false, teams: [] }, reaches_me: false, maintainer: false, waiting: false, shadows_own: false,
  live_note: null, live_published_at: null, updated_at: "2026-12-01T10:00:00Z", ...over,
});
const items = [
  item("earnings-recap", { audience: { org: true, teams: [] }, reaches_me: true, maintainer: true }),
  item("macro-notes", { live_version: null, audience: { org: false, teams: [{ id: "t1", name: "Equity" }] } }),
  item("fresh"),
];

/** Answer by "METHOD pathname", keeping the last body as bytes. */
function serve(routes: Record<string, (body: Uint8Array | undefined, headers: Headers) => Response>) {
  const seen: string[] = [];
  fetchMock.mockImplementation(async (url: URL, init: RequestInit) => {
    const key = `${init?.method ?? "GET"} ${new URL(String(url)).pathname}`;
    seen.push(key);
    const h = routes[key];
    if (!h) throw new Error(`unexpected request ${key}`);
    return h(init?.body as Uint8Array | undefined, new Headers(init?.headers));
  });
  return seen;
}
const list = { "GET /api/v1/org-catalog/items": () => json(200, { items, can_publish: true, deployer: { org: false, teams: [] } }) };

describe("catalog list and show", () => {
  it("lists live version, audience, role and reach", async () => {
    serve(list);
    await run(["catalog", "list"]);
    const text = out.join("");
    expect(text).toMatch(/earnings-recap\s+v2\s+the organization\s+maintainer\s+yes/);
    expect(text).toMatch(/macro-notes\s+not live\s+Equity\s+no/);
    expect(text).toMatch(/fresh\s+v2\s+no one\s+no/);
  });

  it("shows versions newest first with markers, maintainers and audience", async () => {
    const v = (version: number, over = {}) => ({ version, note: `note ${version}`, publisher_name: "Ann", published_at: "2026-12-01T10:00:00Z", content_hash: "h", file_count: 1, archive_bytes: 1, live: false, draft: false, ...over });
    serve({
      ...list,
      "GET /api/v1/org-catalog/items/id-earnings-recap": () =>
        json(200, { ...items[0], versions: [v(1), v(3, { draft: true }), v(2, { live: true })], maintainers: [{ user_id: "u", name: "Ann", email: "a@x.test" }], requests: [], rights: {} }),
    });
    await run(["catalog", "show", "earnings-recap"]);
    const text = out.join("");
    expect(text).toContain("audience: the organization");
    expect(text).toContain("maintainers: Ann");
    expect(text.indexOf("v3")).toBeLessThan(text.indexOf("v2"));
    expect(text.indexOf("v2")).toBeLessThan(text.indexOf("v1"));
    expect(text).toMatch(/v3\s+draft/);
    expect(text).toMatch(/v2\s+live/);
  });

  it("fails with not found for a name the catalog does not have", async () => {
    serve(list);
    const e = await run(["catalog", "show", "nope"]).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(CliError);
    expect((e as CliError).message).toContain('No skill named "nope"');
    expect((e as CliError).code).toBe(Exit.notFound);
  });
});

describe("catalog get and diff", () => {
  const binary = Buffer.from([0, 1, 2, 255, 254]);
  const filesRoute = (version: number, files: Record<string, Buffer | string> = { "SKILL.md": "---\nname: earnings-recap\n---", "scripts/run.py": "print(1)", "t/x.bin": binary }) => ({
    [`GET /api/v1/org-catalog/items/id-earnings-recap/versions/${version}/files`]: () =>
      json(200, { files: Object.entries(files).map(([path, c]) => ({ path, bytes: Buffer.from(c).length, content: Buffer.from(c).toString("base64") })) }),
  });

  it("writes the live version's every file into a folder named for the skill", async () => {
    const cwd = tempDir();
    serve({ ...list, ...filesRoute(2) });
    await run(["catalog", "get", "earnings-recap", "--to", join(cwd, "er")]);
    expect(readFileSync(join(cwd, "er", "scripts", "run.py"), "utf8")).toBe("print(1)");
    expect(readFileSync(join(cwd, "er", "t", "x.bin"))).toEqual(binary);
    expect(out.join("")).toMatch(/^Wrote earnings-recap v2 \(3 files\)/);
  });

  it("chmods a file the server marks executable and leaves the rest alone", async () => {
    const cwd = tempDir();
    serve({
      ...list,
      "GET /api/v1/org-catalog/items/id-earnings-recap/versions/2/files": () =>
        json(200, {
          files: [
            { path: "SKILL.md", bytes: 1, content: Buffer.from("x").toString("base64"), executable: false },
            { path: "scripts/run.sh", bytes: 1, content: Buffer.from("x").toString("base64"), executable: true },
            { path: "old.md", bytes: 1, content: Buffer.from("x").toString("base64") },
          ],
        }),
    });
    await run(["catalog", "get", "earnings-recap", "--to", join(cwd, "er")]);
    expect(statSync(join(cwd, "er", "scripts", "run.sh")).mode & 0o777).toBe(0o755);
    expect(statSync(join(cwd, "er", "SKILL.md")).mode & 0o111).toBe(0);
    expect(statSync(join(cwd, "er", "old.md")).mode & 0o111).toBe(0);
  });

  it("--as writes the renamed SKILL.md into a folder named for the new name", async () => {
    const cwd = tempDir();
    const prev = process.cwd();
    process.chdir(cwd);
    try {
      serve({ ...list, ...filesRoute(2, { "SKILL.md": "---\nname: earnings-recap\ndescription: d\n---\nbody\n", "a.md": "a" }) });
      await run(["catalog", "get", "earnings-recap", "--as", "my-recap"]);
    } finally {
      process.chdir(prev);
    }
    expect(readFileSync(join(cwd, "my-recap", "SKILL.md"), "utf8")).toBe("---\nname: my-recap\ndescription: d\n---\nbody\n");
    expect(out.join("")).toMatch(/^Wrote earnings-recap v2 as my-recap \(2 files\)/);
  });

  it("--as refuses a bad name before any request, and a SKILL.md with no name", async () => {
    const cwd = tempDir();
    const seen = serve({ ...list, ...filesRoute(2) });
    for (const bad of ["Bad", "a--b", "-a", "a-", "a_b", "x".repeat(65)])
      await expect(run(["catalog", "get", "earnings-recap", "--as", bad, "--to", join(cwd, "n")])).rejects.toMatchObject({ code: Exit.usage });
    expect(seen).toEqual([]);
    serve({ ...list, ...filesRoute(2, { "SKILL.md": "no frontmatter" }) });
    await expect(run(["catalog", "get", "earnings-recap", "--as", "ok", "--to", join(cwd, "n")])).rejects.toMatchObject({ code: Exit.usage });
    expect(existsSync(join(cwd, "n"))).toBe(false);
  });

  it("takes a version and refuses a folder that is not empty", async () => {
    const cwd = tempDir();
    writeFileSync(join(cwd, "keep.md"), "mine");
    const seen = serve({ ...list, ...filesRoute(1) });
    await expect(run(["catalog", "get", "earnings-recap", "v1", "--to", cwd])).rejects.toMatchObject({ code: Exit.usage });
    expect(seen).not.toContain("GET /api/v1/org-catalog/items/id-earnings-recap/versions/1/files");
  });

  it("refuses a path that leaves the folder", async () => {
    const cwd = tempDir();
    serve({ ...list, ...filesRoute(2, { "../evil.md": "x" }) });
    await expect(run(["catalog", "get", "earnings-recap", "--to", join(cwd, "er")])).rejects.toMatchObject({ code: Exit.error });
    expect(existsSync(join(cwd, "evil.md"))).toBe(false);
  });

  it("prints what changed file by file, with why a diff is missing and a changed executable bit", async () => {
    let query = "";
    fetchMock.mockImplementation(async (url: URL) => {
      const u = new URL(String(url));
      if (u.pathname === "/api/v1/org-catalog/items") return json(200, { items });
      query = u.search;
      return json(200, {
        from_version: 1, to_version: 2, truncated: false,
        files: [
          { path: "SKILL.md", change: "changed", diff: "--- v1/SKILL.md\n+++ v2/SKILL.md\n-a\n+b\n", omitted: null, mode: null },
          { path: "t/x.bin", change: "added", diff: null, omitted: "binary", mode: null },
          { path: "run.sh", change: "changed", diff: "", omitted: null, mode: "+x" },
          { path: "old.sh", change: "changed", diff: null, omitted: "cap", mode: "-x" },
        ],
      });
    });
    await run(["catalog", "diff", "earnings-recap", "1", "v2"]);
    expect(query).toBe("?from=1&to=2");
    const text = out.join("");
    expect(text).toContain("v1 -> v2: 4 files changed");
    expect(text).toContain("added t/x.bin (binary)\n");
    expect(text).toContain("+b");
    expect(text).toContain("changed run.sh (now executable)\n");
    expect(text).toMatch(/changed old\.sh \(no longer executable; left out: the diff passed its size limit;/);
  });
});

describe("renameSkill", () => {
  it("rewrites only the name line, quoted or not, keeping CRLF", () => {
    expect(renameSkill("---\nname: old\ndescription: d\n---\nname: old\n", "new")).toBe("---\nname: new\ndescription: d\n---\nname: old\n");
    expect(renameSkill('---\nname: "old"\n---\n', "new")).toBe("---\nname: new\n---\n");
    expect(renameSkill("---\nname: 'old'\n---\n", "new")).toBe("---\nname: new\n---\n");
    expect(renameSkill("---\r\nname: old\r\ndescription: d\r\n---\r\nbody\r\n", "new")).toBe("---\r\nname: new\r\ndescription: d\r\n---\r\nbody\r\n");
  });

  it("replaces a block scalar's continuation lines and takes a quoted key", () => {
    expect(renameSkill("---\nname: >-\n  old\n\ndescription: d\n---\nbody\n", "new")).toBe("---\nname: new\n\ndescription: d\n---\nbody\n");
    expect(renameSkill("---\nname:\n  old\n---\n", "new")).toBe("---\nname: new\n---\n");
    expect(renameSkill("---\r\ndescription: d\r\nname: |-\r\n  old\r\n---\r\n", "new")).toBe("---\r\ndescription: d\r\nname: new\r\n---\r\n");
    expect(renameSkill('---\n"name": old\nmetadata:\n  name: x\n---\n', "new")).toBe("---\nname: new\nmetadata:\n  name: x\n---\n");
    expect(renameSkill("---\n'name' : old # was\n---\n", "new")).toBe("---\nname: new\n---\n");
  });

  it("quotes a name YAML would read as a number or a boolean", () => {
    expect(renameSkill("---\nname: old\n---\n", "123")).toBe("---\nname: '123'\n---\n");
    expect(renameSkill("---\nname: old\n---\n", "true")).toBe("---\nname: 'true'\n---\n");
  });

  it("is null without frontmatter or a name in it", () => {
    expect(renameSkill("# title\nname: old\n", "new")).toBeNull();
    expect(renameSkill("---\ndescription: d\n---\nname: old\n", "new")).toBeNull();
    expect(renameSkill("---\nname: old\n", "new")).toBeNull();
    expect(renameSkill("---\nnames: old\n---\n", "new")).toBeNull();
  });

  it("is null for a form one line cannot rename", () => {
    expect(renameSkill("---\n{name: old, description: d}\n---\n", "new")).toBeNull();
    expect(renameSkill("---\n{\nname: old,\ndescription: d}\n---\n", "new")).toBeNull();
    expect(renameSkill("---\n  name: old\n  description: d\n---\n", "new")).toBeNull();
    expect(renameSkill("---\nname: a\nname: old\n---\n", "new")).toBeNull();
    expect(renameSkill('---\nname: "ol\\\nd"\n---\n', "new")).toBeNull();
    // A quoted value running onto later lines: one of them can look like a key.
    expect(renameSkill(`---\ndescription: 'intro\n"name": fake\nend'\n"na\\u006de": old\n---\n`, "new")).toBeNull();
    expect(renameSkill('---\ndescription: "a\n  b"\nname: old\n---\n', "new")).toBeNull();
    expect(renameSkill('---\nname: old\n"na\\u006de": old\ndescription: d\n---\n', "new")).toBeNull();
  });
});
