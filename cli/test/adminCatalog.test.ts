import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { inflateRawSync } from "node:zlib";
import { describe, expect, it, vi } from "vitest";
import { CliError, Exit } from "../src/errors.js";
import { help, unmatchedHelp } from "../src/help.js";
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

const CATALOG = "/api/v1/org-catalog";
const item = (name: string, over = {}) => ({
  item_id: `id-${name}`, kind: "skill", name, description: `${name} skill`, live_version: 3, draft_version: 4, last_version: 4,
  audience: { org: false, teams: [{ id: "t-eq", name: "Equity" }] }, reaches_me: true, maintainer: true, waiting: false,
  shadows_own: false, live_note: null, live_published_at: null, updated_at: "2026-12-01T10:00:00Z", ...over,
});
const items = [item("dcf"), item("fresh", { live_version: null, draft_version: null, last_version: 1, audience: { org: false, teams: [] } })];
const page = {
  items,
  can_publish: true,
  deployer: { org: true, teams: [{ id: "t-macro", name: "Macro" }] },
  teams: [{ id: "t-eq", name: "Equity" }, { id: "t-credit", name: "Credit" }],
};
const detail = (over = {}) => ({
  ...items[0], versions: [], requests: [], rights: {},
  maintainers: [{ user_id: "u-ann", name: "Ann", email: "Ann@X.test" }, { user_id: "u-bo", name: "Bo", email: "bo@x.test" }],
  ...over,
});

interface Sent {
  method: string;
  path: string;
  query: Record<string, string>;
  body: unknown;
  bytes?: Uint8Array;
  contentType: string | null;
}

/** Answer by "METHOD path"; every request is recorded with its query and its body. */
function serve(routes: Record<string, () => Response>): Sent[] {
  const sent: Sent[] = [];
  fetchMock.mockImplementation(async (url: URL, init: RequestInit) => {
    const u = new URL(String(url));
    const method = init?.method ?? "GET";
    const raw = init?.body instanceof Uint8Array ? init.body : undefined;
    sent.push({
      method,
      path: u.pathname,
      query: Object.fromEntries(u.searchParams),
      body: typeof init?.body === "string" ? JSON.parse(init.body) : undefined,
      bytes: raw,
      contentType: new Headers(init?.headers).get("content-type"),
    });
    const h = routes[`${method} ${u.pathname}`];
    if (!h) throw new Error(`unexpected request ${method} ${u.pathname}`);
    return h();
  });
  return sent;
}
const listing = { [`GET ${CATALOG}/items`]: () => json(200, page) };
const last = (sent: Sent[]) => sent.at(-1)!;
const failure = async (argv: string[]) => {
  const e = await run(argv).catch((x: unknown) => x);
  expect(e).toBeInstanceOf(CliError);
  return e as CliError;
};

describe("la admin catalog publish", () => {
  const skill = () => {
    const dir = tempDir();
    mkdirSync(join(dir, "scripts"));
    writeFileSync(join(dir, "SKILL.md"), "---\nname: dcf\ndescription: d\n---\n");
    writeFileSync(join(dir, "scripts", "run.py"), "print(1)");
    writeFileSync(join(dir, ".env"), "SECRET=1");
    return dir;
  };

  it("sends the folder as a zip with the note, and says it is live", async () => {
    const sent = serve({ [`POST ${CATALOG}/publish-zip`]: () => json(200, { item: items[0], version: 4, created: false }) });
    await run(["admin", "catalog", "publish", skill(), "--note", "fix WACC"]);
    const req = last(sent);
    expect(req.query).toEqual({ note: "fix WACC" });
    expect(req.contentType).toBe("application/zip");
    const zip = Buffer.from(req.bytes!);
    expect(zip.readUInt32LE(0)).toBe(0x04034b50);
    const name = zip.subarray(30, 30 + zip.readUInt16LE(26)).toString();
    expect(name).toBe("SKILL.md");
    expect(zip.includes(Buffer.from(".env"))).toBe(false);
    // Stored or deflated, whichever is smaller with this zlib build.
    const start = 30 + name.length + zip.readUInt16LE(28);
    const body = zip.subarray(start, start + zip.readUInt32LE(18));
    const data = zip.readUInt16LE(8) === 8 ? inflateRawSync(body) : body;
    expect(data.toString()).toContain("name: dcf");
    expect(out.join("")).toBe("Published dcf v4, live.\n");
  });

  it("publishes a draft, and says a new skill reaches no one yet", async () => {
    const sent = serve({ [`POST ${CATALOG}/publish-zip`]: () => json(200, { item: items[1], version: 1, created: true }) });
    await run(["admin", "catalog", "publish", skill(), "--note", "first", "--draft"]);
    expect(last(sent).query).toEqual({ note: "first", draft: "true" });
    expect(out.join("")).toBe(
      "Published fresh v1, a draft (only you get it until it is made live). A new skill reaches no one until an admin sets its audience.\n",
    );
  });

  it("needs a note, and sends nothing for a folder without a SKILL.md", async () => {
    serve({});
    expect((await failure(["admin", "catalog", "publish", tempDir()])).code).toBe(Exit.usage);
    expect((await failure(["admin", "catalog", "publish", tempDir(), "--note", "n"])).message).toContain("no SKILL.md");
    expect(fetchMock).not.toHaveBeenCalled();
  });
});

describe("la admin catalog versions", () => {
  it("makes a version live", async () => {
    const sent = serve({ ...listing, [`POST ${CATALOG}/items/id-dcf/live`]: () => json(200, detail()) });
    await run(["admin", "catalog", "live", "dcf", "v3"]);
    expect(last(sent)).toMatchObject({ method: "POST", path: `${CATALOG}/items/id-dcf/live`, body: { version: 3 } });
    expect(out.join("")).toBe("dcf v3 is live.\n");
  });

  it("unpublishes the live version it listed", async () => {
    const sent = serve({ ...listing, [`POST ${CATALOG}/items/id-dcf/unpublish`]: () => json(200, detail({ live_version: null })) });
    await run(["admin", "catalog", "unpublish", "dcf"]);
    expect(last(sent)).toMatchObject({ query: { version: "3" }, body: undefined });
  });

  it("discards the draft it listed", async () => {
    const sent = serve({ ...listing, [`DELETE ${CATALOG}/items/id-dcf/draft`]: () => json(200, detail({ draft_version: null })) });
    await run(["admin", "catalog", "discard", "dcf"]);
    expect(last(sent)).toMatchObject({ method: "DELETE", query: { version: "4" } });
    expect(out.join("")).toBe("Dropped dcf's draft, v4; it stays in the history.\n");
  });

  it("refuses with nothing live or no draft, sending nothing", async () => {
    const sent = serve(listing);
    expect((await failure(["admin", "catalog", "unpublish", "fresh"])).code).toBe(Exit.conflict);
    expect((await failure(["admin", "catalog", "discard", "fresh"])).code).toBe(Exit.conflict);
    expect(sent.every((s) => s.method === "GET")).toBe(true);
  });

  it("fails with not found for a name the catalog does not have", async () => {
    serve(listing);
    expect((await failure(["admin", "catalog", "live", "nope", "1"])).code).toBe(Exit.notFound);
  });
});

describe("la admin catalog maintainers add and remove", () => {
  it("adds one by email", async () => {
    const sent = serve({ ...listing, [`POST ${CATALOG}/items/id-dcf/maintainers`]: () => json(200, detail()) });
    await run(["admin", "catalog", "maintainers", "add", "dcf", "cy@x.test"]);
    expect(last(sent)).toMatchObject({ method: "POST", path: `${CATALOG}/items/id-dcf/maintainers`, body: { email: "cy@x.test" } });
    expect(out.join("")).toBe("cy@x.test maintains dcf.\n");
  });

  it("removes one by an email in any case, by their user id", async () => {
    const sent = serve({
      ...listing,
      [`GET ${CATALOG}/items/id-dcf`]: () => json(200, detail()),
      [`DELETE ${CATALOG}/items/id-dcf/maintainers/u-ann`]: () => json(200, detail()),
    });
    await run(["admin", "catalog", "maintainers", "remove", "dcf", "ann@x.TEST"]);
    expect(last(sent)).toMatchObject({ method: "DELETE", path: `${CATALOG}/items/id-dcf/maintainers/u-ann` });
    expect(out.join("")).toBe("ann@x.TEST no longer maintains dcf.\n");
  });

  it("prints the same record for --json whether or not the caller still sees the skill", async () => {
    serve({
      ...listing,
      [`GET ${CATALOG}/items/id-dcf`]: () => json(200, detail()),
      [`DELETE ${CATALOG}/items/id-dcf/maintainers/u-ann`]: () => json(200, detail()),
      [`DELETE ${CATALOG}/items/id-dcf/maintainers/u-bo`]: () => new Response(null, { status: 204 }),
    });
    await run(["admin", "catalog", "maintainers", "remove", "dcf", "ann@x.test", "--json"]);
    await run(["admin", "catalog", "maintainers", "remove", "dcf", "bo@x.test", "--json"]);
    expect(out.join("").trim().split("\n").map((l) => JSON.parse(l))).toEqual([
      { item_id: "id-dcf", user_id: "u-ann", removed: true, visible: true },
      { item_id: "id-dcf", user_id: "u-bo", removed: true, visible: false },
    ]);
  });

  it("says so when removing yourself leaves you unable to see it", async () => {
    serve({
      ...listing,
      [`GET ${CATALOG}/items/id-dcf`]: () => json(200, detail()),
      [`DELETE ${CATALOG}/items/id-dcf/maintainers/u-bo`]: () => new Response(null, { status: 204 }),
    });
    await run(["admin", "catalog", "maintainers", "remove", "dcf", "bo@x.test"]);
    expect(out.join("")).toBe("bo@x.test no longer maintains dcf, and you no longer see it.\n");
  });

  it("refuses an email that maintains nothing here, and the old word order", async () => {
    const sent = serve({ ...listing, [`GET ${CATALOG}/items/id-dcf`]: () => json(200, detail()) });
    const e = await failure(["admin", "catalog", "maintainers", "remove", "dcf", "zed@x.test"]);
    expect(e.code).toBe(Exit.notFound);
    expect(e.message).toContain("Ann@X.test, bo@x.test");
    expect(sent.every((s) => s.method === "GET")).toBe(true);
    const old = unmatchedHelp(["admin", "catalog", "maintainers", "dcf", "add", "bo@x.test"], false);
    expect(old).toMatchObject({ stream: "stderr", code: Exit.usage });
    expect(old.text).toMatch(/^Unknown command: admin catalog maintainers dcf\n\n {2}admin catalog maintainers add <name> <email>/);
  });
});

describe("la admin catalog ask", () => {
  it("asks for teams of yours by name, in any case", async () => {
    const sent = serve({ ...listing, [`POST ${CATALOG}/items/id-dcf/requests`]: () => json(200, detail()) });
    await run(["admin", "catalog", "ask", "dcf", "--team", "equity", "--team", "Credit", "--note", "they model DCFs"]);
    expect(last(sent).body).toEqual({ org: false, team_ids: ["t-eq", "t-credit"], note: "they model DCFs" });
    expect(out.join("")).toBe("Asked for dcf to reach Equity and Credit.\n");
  });

  it("asks for the organization", async () => {
    const sent = serve({ ...listing, [`POST ${CATALOG}/items/id-dcf/requests`]: () => json(200, detail()) });
    await run(["admin", "catalog", "ask", "dcf", "--org", "--note", "everyone"]);
    expect(last(sent).body).toEqual({ org: true, team_ids: [], note: "everyone" });
  });

  it("refuses a team that is not yours, naming the ones that are", async () => {
    const sent = serve(listing);
    const e = await failure(["admin", "catalog", "ask", "dcf", "--team", "Macro", "--note", "n"]);
    expect(e.code).toBe(Exit.usage);
    expect(e.message).toBe('No team named "Macro"; the teams you can name: Credit, Equity');
    expect(sent.every((s) => s.method === "GET")).toBe(true);
  });

  it("needs exactly one of --org and --team, and a note", async () => {
    serve(listing);
    expect((await failure(["admin", "catalog", "ask", "dcf", "--note", "n"])).message).toContain("exactly one");
    expect((await failure(["admin", "catalog", "ask", "dcf", "--org", "--team", "Equity", "--note", "n"])).code).toBe(Exit.usage);
    expect((await failure(["admin", "catalog", "ask", "dcf", "--org"])).code).toBe(Exit.usage);
  });
});

describe("la admin catalog audience", () => {
  const put = `PUT ${CATALOG}/items/id-dcf/audience`;

  it("sets teams from where you may deploy and the current audience, sending the audience it read", async () => {
    const sent = serve({
      ...listing,
      [put]: () => json(200, detail({ audience: { org: false, teams: [{ id: "t-macro", name: "Macro" }, { id: "t-eq", name: "Equity" }] } })),
    });
    await run(["admin", "catalog", "audience", "dcf", "--team", "macro", "--team", "Equity"]);
    expect(last(sent).body).toEqual({ org: false, team_ids: ["t-macro", "t-eq"], expected: { org: false, team_ids: ["t-eq"] } });
    expect(out.join("")).toBe("dcf now reaches Macro and Equity.\n");
  });

  it("sets the organization, or no one", async () => {
    const sent = serve({ ...listing, [put]: () => json(200, detail({ audience: { org: true, teams: [] } })) });
    await run(["admin", "catalog", "audience", "dcf", "--org"]);
    expect(last(sent).body).toEqual({ org: true, team_ids: [], expected: { org: false, team_ids: ["t-eq"] } });
    expect(out.join("")).toBe("dcf now reaches the organization.\n");
    serve({ ...listing, [put]: () => json(200, detail({ audience: { org: false, teams: [] } })) });
    await run(["admin", "catalog", "audience", "dcf", "--none"]);
    expect(out.join("")).toContain("dcf now reaches no one.\n");
  });

  it("refuses a team you cannot name there, and two forms at once", async () => {
    serve(listing);
    const e = await failure(["admin", "catalog", "audience", "dcf", "--team", "Credit"]);
    expect(e.message).toBe('No team named "Credit"; the teams you can name: Equity, Macro');
    expect((await failure(["admin", "catalog", "audience", "dcf", "--org", "--none"])).message).toContain("exactly one");
    expect((await failure(["admin", "catalog", "audience", "dcf"])).code).toBe(Exit.usage);
  });

  it("refuses a name two teams share, asking for an id", async () => {
    serve({
      [`GET ${CATALOG}/items`]: () =>
        json(200, { ...page, deployer: { org: false, teams: [{ id: "t-1", name: "Ops" }, { id: "t-2", name: "ops" }] } }),
    });
    const e = await failure(["admin", "catalog", "audience", "dcf", "--team", "OPS"]);
    expect(e.code).toBe(Exit.usage);
    expect(e.message).toContain("name one by its id");
  });
});

describe("la admin catalog requests and dismiss", () => {
  it("lists open requests", async () => {
    serve({
      ...listing,
      [`GET ${CATALOG}/items/id-dcf`]: () =>
        json(200, detail({
          requests: [
            { request_id: "r1", org: false, teams: [{ id: "t-eq", name: "Equity" }], note: "for the desk", requested_by_name: "Cy", requested_at: "2026-12-02T09:30:00Z" },
            { request_id: "r2", org: true, teams: [], note: "everyone", requested_by_name: null, requested_at: "2026-12-03T09:30:00Z" },
          ],
        })),
    });
    await run(["admin", "catalog", "requests", "dcf"]);
    const text = out.join("");
    expect(text).toMatch(/^ID\s+ASKED_BY\s+FOR\s+NOTE\s+ASKED/);
    expect(text).toMatch(/r1\s+Cy\s+Equity\s+for the desk\s+2026-12-02 09:30/);
    expect(text).toMatch(/r2\s+a colleague\s+the organization\s+everyone/);
  });

  it("says when there are none", async () => {
    serve({ ...listing, [`GET ${CATALOG}/items/id-dcf`]: () => json(200, detail()) });
    await run(["admin", "catalog", "requests", "dcf"]);
    expect(out.join("")).toBe("No open requests.\n");
  });

  it("dismisses one by id", async () => {
    const sent = serve({ [`DELETE ${CATALOG}/requests/r1`]: () => new Response(null, { status: 204 }) });
    await run(["admin", "catalog", "dismiss", "r1"]);
    expect(sent).toHaveLength(1);
    expect(last(sent)).toMatchObject({ method: "DELETE", path: `${CATALOG}/requests/r1` });
    expect(out.join("")).toBe("Dismissed request r1.\n");
  });
});

describe("help for the admin commands", () => {
  it("leaves them out of the command list", () => {
    expect(help()).not.toMatch(/\badmin\b/);
  });

  it("lists them all when the group is named, by its first word or both", () => {
    for (const words of [["admin", "--help"], ["admin", "catalog", "--help"]]) {
      const shown = unmatchedHelp(words, false);
      expect(shown).toMatchObject({ stream: "stdout", code: Exit.ok });
      const lines = shown.text.split("\n").filter((l) => /^ {2}admin catalog /.test(l));
      expect(lines.map((l) => l.trim().split(" ")[2])).toEqual([
        "publish", "live", "unpublish", "discard", "maintainers", "maintainers", "ask", "audience", "requests", "dismiss",
      ]);
    }
    expect(unmatchedHelp(["admin"], false)).toMatchObject({ stream: "stderr", code: Exit.usage });
    expect(unmatchedHelp(["admin", "catalog"], false).text).toContain("admin catalog publish <folder> --note T [--draft]");
  });

  it("names an unknown command under the group, with the group's commands", () => {
    const shown = unmatchedHelp(["admin", "catalog", "bogus"], false);
    expect(shown).toMatchObject({ stream: "stderr", code: Exit.usage });
    expect(shown.text).toMatch(/^Unknown command: admin catalog bogus\n\n {2}admin catalog publish/);
  });

  it("keeps a visible group's list and an unknown word's help as they were", () => {
    const threads = unmatchedHelp(["threads", "--help"], false);
    expect(threads.stream).toBe("stdout");
    expect(threads.text).toMatch(/^ {2}threads list/);
    expect(threads.text).not.toContain("drive");
    expect(unmatchedHelp(["threads", "bogus"], false).text).toMatch(/^Unknown command: threads bogus\n\n {2}threads list/);
    expect(unmatchedHelp(["bogus"], false).text).toBe(`Unknown command: bogus\n\n${help()}`);
    expect(unmatchedHelp([], false)).toMatchObject({ stream: "stdout", code: Exit.usage, text: help() });
  });
});
