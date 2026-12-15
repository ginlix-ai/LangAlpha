import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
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
    expect(text).toMatch(/earnings-recap\s+v2\s+organization\s+maintainer\s+yes/);
    expect(text).toMatch(/macro-notes\s+not live\s+Equity\s+no/);
    expect(text).toMatch(/fresh\s+v2\s+no audience yet\s+no/);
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
    expect(text).toContain("audience: organization");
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

  it("prints what changed file by file", async () => {
    let query = "";
    fetchMock.mockImplementation(async (url: URL) => {
      const u = new URL(String(url));
      if (u.pathname === "/api/v1/org-catalog/items") return json(200, { items });
      query = u.search;
      return json(200, {
        from_version: 1, to_version: 2, truncated: false,
        files: [
          { path: "SKILL.md", change: "changed", diff: "--- v1/SKILL.md\n+++ v2/SKILL.md\n-a\n+b\n", binary: false },
          { path: "t/x.bin", change: "added", diff: null, binary: true },
        ],
      });
    });
    await run(["catalog", "diff", "earnings-recap", "1", "v2"]);
    expect(query).toBe("?from=1&to=2");
    expect(out.join("")).toContain("v1 -> v2: 2 files changed");
    expect(out.join("")).toContain("added t/x.bin (binary)");
    expect(out.join("")).toContain("+b");
  });
});
