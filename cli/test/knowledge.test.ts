import { describe, expect, it } from "vitest";
import { CliError, Exit } from "../src/errors.js";
import { fetchMock, json, out, run, useDriveHarness } from "./driveHarness.js";

useDriveHarness();

const ROOT = "11111111-2222-4333-8444-555555555555";
const kb = { id: "k1", kind: "team", name: "Equity", folder: "kb-team-eq", purpose: "knowledge", team_id: "t1", can_publish: true, manager: false };
const item = (path: string, over = {}) => ({
  root_entry_id: path === "playbook.md" ? ROOT : "99999999-2222-4333-8444-555555555555",
  path, kind: "file", title: path, summary: null, publisher_id: "u", publisher_name: "Ann", yours: false,
  may_change: false, seq: 2, published_at: "2026-12-01T10:00:00Z", first_published_at: "2026-11-01T10:00:00Z", ...over,
});

/** Answer by "METHOD pathname"; records bodies. */
function serve(routes: Record<string, (u: URL, body: any) => Response>) {
  fetchMock.mockImplementation(async (url: URL, init: RequestInit) => {
    const u = new URL(String(url));
    const key = `${init?.method ?? "GET"} ${u.pathname}`;
    const h = routes[key];
    if (!h) throw new Error(`unexpected request ${key}`);
    return h(u, init?.body ? JSON.parse(String(init.body)) : undefined);
  });
}
const spaces = {};

describe("knowledge", () => {
  it("lists the knowledge bases", async () => {
    let purpose: string | null = null;
    serve({
      "GET /api/v1/drive/spaces": (u) => {
        purpose = u.searchParams.get("purpose");
        return json(200, { spaces: [kb] });
      },
    });
    await run(["knowledge", "spaces"]);
    expect(purpose).toBe("knowledge");
    expect(out.join("")).toMatch(/kb-team-eq\s+Equity\s+team\s+yes/);
  });

  it("lists no knowledge bases from a server that ignores the purpose and sends Drive spaces", async () => {
    const drive = { id: "d1", kind: "personal", name: "Personal", folder: "personal" };
    serve({ "GET /api/v1/drive/spaces": () => json(200, { spaces: [drive, { ...drive, id: "d2", folder: "team-eq", purpose: "files" }, { ...kb, id: "k2", folder: "kb-org" }] }) });
    await run(["knowledge", "spaces"]);
    expect(out.join("")).toContain("kb-org");
    expect(out.join("")).not.toContain("personal");
    expect(out.join("")).not.toContain("team-eq");
  });

  it("lists entries across pages and marks a changed source", async () => {
    serve({
      ...spaces,
      "GET /api/v1/knowledge/kb-team-eq/entries": (u) =>
        u.searchParams.get("cursor")
          ? json(200, { entries: [item("b.md")], next_cursor: null })
          : json(200, { entries: [item("playbook.md", { source_changed: true })], next_cursor: "c2" }),
    });
    await run(["knowledge", "ls", "kb-team-eq"]);
    const text = out.join("");
    expect(text).toMatch(/playbook\.md.*source changed/);
    expect(text).toContain("b.md");
  });

  it("passes an entry given by path or mount path to history and unpublish with no lookup", async () => {
    serve({
      "GET /api/v1/knowledge/kb-team-eq/entries/playbook.md/history": () =>
        json(200, { publications: [{ publication_id: "p", seq: 1, title: "Playbook", summary: null, note: "first", publisher_id: "u", publisher_name: "Ann", yours: true, published_at: "2026-12-01T10:00:00Z", files: [] }] }),
      [`POST /api/v1/knowledge/kb-team-eq/entries/${ROOT}/unpublish`]: () => json(200, { trash_id: "tr1" }),
      "POST /api/v1/knowledge/kb-team-eq/entries/playbook.md/unpublish": () => json(200, { trash_id: "tr2" }),
    });
    await run(["knowledge", "history", "kb-team-eq", "playbook.md/"]);
    expect(out.join("")).toMatch(/1\s+2026-12-01 10:00\s+you\s+Playbook\s+first/);
    out.length = 0;
    await run(["knowledge", "unpublish", "kb-team-eq", ".agents/drive/kb-team-eq/playbook.md"]);
    expect(out.join("")).toMatch(/Unpublished/);
    await run(["knowledge", "unpublish", "kb-team-eq", ROOT]);
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it("publishes a Drive path given as a mount path and says where it landed", async () => {
    let body: any;
    serve({
      ...spaces,
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        body = b;
        return json(200, { entry: item("notes.md", { title: "Notes", seq: 1 }), created: true });
      },
    });
    await run(["knowledge", "publish", ".agents/drive/team-x/notes.md", "--to", "kb-team-eq", "--title", "Notes"]);
    expect(body).toMatchObject({ source: { kind: "drive", space: "team-x", path: "notes.md" }, title: "Notes" });
    expect(body.entry).toBeUndefined();
    expect(out.join("")).toContain("Published Notes at .agents/drive/kb-team-eq/notes.md");
  });

  it("updates an entry from a named source, sending the entry as typed", async () => {
    let body: any;
    serve({
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        body = b;
        return json(200, { entry: item("playbook.md", { seq: 3 }), created: false });
      },
    });
    await run(["knowledge", "publish", "a/p.md", "--space", "personal", "--to", "kb-team-eq", "--update", "playbook.md", "--note", "fixed"]);
    expect(body).toMatchObject({ source: { kind: "drive", space: "personal", path: "a/p.md" }, entry: "playbook.md", note: "fixed" });
    expect(out.join("")).toMatch(/^Updated /);
  });

  it("updates an entry from its last source when only --update is given", async () => {
    let body: any;
    serve({
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        body = b;
        return json(200, { entry: item("playbook.md", { seq: 3 }), created: false });
      },
    });
    await run(["knowledge", "publish", "--to", "kb-team-eq", "--update", ROOT]);
    expect(body.entry).toBe(ROOT);
    expect("source" in body).toBe(false);
  });

  it("strips only the mount path of the --to knowledge base from --update", async () => {
    const sent: unknown[] = [];
    serve({
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        sent.push((b as { entry: unknown }).entry);
        return json(200, { entry: item("playbook.md", { seq: 3 }), created: false });
      },
    });
    await run(["knowledge", "publish", "--to", "kb-team-eq", "--update", "/w/.agents/drive/kb-team-eq/plays/a.md"]);
    await run(["knowledge", "publish", "--to", "kb-team-eq", "--update", ".agents/drive/kb-org/a.md"]);
    expect(sent).toEqual(["plays/a.md", ".agents/drive/kb-org/a.md"]);
  });

  it("strips the mount folder when the knowledge base is named by its id", async () => {
    const sent: unknown[] = [];
    serve({
      "GET /api/v1/drive/spaces": () => json(200, { spaces: [kb] }),
      "POST /api/v1/knowledge/k1/publish": (_u, b) => {
        sent.push((b as { entry: unknown }).entry);
        return json(200, { entry: item("playbook.md", { seq: 3 }), created: false });
      },
    });
    await run(["knowledge", "publish", "--to", "k1", "--update", ".agents/drive/kb-team-eq/plays/a.md"]);
    await run(["knowledge", "publish", "--to", "k1", "--update", "plays/b.md"]);
    expect(sent).toEqual(["plays/a.md", "plays/b.md"]);
  });

  it("publishes a thread, and refuses naming both or neither source", async () => {
    let body: any;
    serve({
      ...spaces,
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        body = b;
        return json(200, { entry: item("t.md"), created: true });
      },
    });
    await run(["knowledge", "publish", "--thread", "abc", "--to", "kb-team-eq"]);
    expect(body.source).toEqual({ kind: "thread", thread_id: "abc" });
    await expect(run(["knowledge", "publish", "--to", "kb-team-eq"])).rejects.toThrow(/Name what to publish/);
    await expect(run(["knowledge", "publish", "x.md", "--thread", "abc", "--to", "kb-team-eq"])).rejects.toThrow(/Name what to publish/);
  });

  it("publishes a thread named by its handle as the thread's id", async () => {
    const id = "e43447d6-eedb-4a09-8283-25b3352b7732";
    let body: any;
    serve({
      "GET /api/v1/threads/by-handle/nvidia-revenue-3669": () => json(200, { thread_id: id, handle: "nvidia-revenue-3669" }),
      "POST /api/v1/knowledge/kb-team-eq/publish": (_u, b) => {
        body = b;
        return json(200, { entry: item("t.md"), created: true });
      },
    });
    await run(["knowledge", "publish", "--thread", "nvidia-revenue-3669", "--to", "kb-team-eq"]);
    expect(body.source).toEqual({ kind: "thread", thread_id: id });
  });

  it("refuses --path for a thread, whose page --title names", async () => {
    serve({ ...spaces });
    const err = await run(["knowledge", "publish", "--thread", "abc", "--path", "q3", "--to", "kb-team-eq"]).catch((e) => e);
    expect(err).toBeInstanceOf(CliError);
    expect(err.message).toMatch(/--title, not --path/);
    expect(err.code).toBe(Exit.usage);
  });

  it("says how to publish over or beside an entry whose name is taken", async () => {
    serve({
      ...spaces,
      "POST /api/v1/knowledge/kb-team-eq/publish": () =>
        json(409, { detail: { type: "exists", message: "p.md is already an entry in this knowledge base.", path: "p.md" } }),
    });
    const err = await run(["knowledge", "publish", "a/p.md", "--to", "kb-team-eq"]).catch((e) => e);
    expect(err.message).toBe(
      "p.md is already an entry in this knowledge base. To publish a new version of it, add --update p.md; to publish beside it, pass --path <another name>.",
    );
  });

  it("offers --title, not --path, when a thread's page name is taken", async () => {
    serve({
      "POST /api/v1/knowledge/kb-team-eq/publish": () =>
        json(409, { detail: { type: "exists", message: "q3 is already an entry in this knowledge base.", path: "q3" } }),
    });
    const err = await run(["knowledge", "publish", "--thread", "abc", "--to", "kb-team-eq"]).catch((e) => e);
    expect(err.message).toBe(
      "q3 is already an entry in this knowledge base. To publish a new version of it, add --update q3; to publish beside it, pass --title <another name>.",
    );
  });

  it("shows the server's read-only refusal from a drive write as it is", async () => {
    const message =
      "kb-org is a knowledge base, which changes only by publishing to it. Change it only when the user asks: copy it into `personal/`, change it there, " +
      "then `la knowledge publish <drive path> --to kb-org`, with `--update <entry>` for an entry `la knowledge ls kb-org` already lists.";
    serve({ "POST /api/v1/drive/kb-org/trash": () => json(403, { detail: { code: "read_only", message } }) });
    const err = await run(["drive", "rm", ".agents/drive/kb-org/a.md"]).catch((e) => e);
    expect(err).toBeInstanceOf(CliError);
    expect(err.message).toBe(message);
  });
});
