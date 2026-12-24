import { createHash } from "node:crypto";
import { readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { getFile } from "../src/commands/driveTransfer.js";
import { Api } from "../src/http.js";
import { credential, json, localFile, serve, tempDir, useDriveHarness } from "./driveHarness.js";

// A download's earlier files, reopened on a system without O_NOFOLLOW (as on
// Windows) and when an open fails for a reason that says nothing about them.

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  return { ...actual, constants: { ...actual.constants, O_NOFOLLOW: undefined } };
});

/** Paths whose opens fail as a process out of file descriptors would. */
const exhausted = new Set<string>();

vi.mock("node:fs/promises", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs/promises")>();
  return {
    ...actual,
    open: (path: string, ...rest: unknown[]) => {
      if (exhausted.has(path)) return Promise.reject(Object.assign(new Error(`EMFILE: too many open files, open '${path}'`), { code: "EMFILE" }));
      return (actual.open as (...a: unknown[]) => unknown)(path, ...rest);
    },
  };
});

vi.mock("../src/rawHttp.js", () => ({
  rawResponse: () => {
    throw new Error("a signed download is not part of these tests");
  },
}));

useDriveHarness();

const bytes = Buffer.from([4, 5, 6]);
const sha256 = createHash("sha256").update(bytes).digest("hex");
const route = () =>
  serve({
    "GET /content/link": () =>
      json(200, { url: "/api/v1/drive/personal/content?id=e1&seq=1&download=true", signed: false, size: 3, sha256, name: "a.bin" }),
    "GET /content": () => new Response(bytes, { status: 206 }),
  });
const get = (out: string) => getFile({ api: new Api(credential), base: "/api/v1/drive/personal", path: "a.bin", force: false, quiet: true, out });
const savedState = JSON.stringify({ sha256, size: 3, chunk: 16 * 1024 * 1024, done: [] });

describe("a download's earlier files where opens follow links", () => {
  it("never writes through a link planted at the partial file", async () => {
    const dest = join(tempDir(), "out.bin");
    const victim = localFile("victim", "abc");
    writeFileSync(join(dirname(dest), ".out.bin.la-part.json"), savedState);
    symlinkSync(victim, join(dirname(dest), ".out.bin.la-part"));
    route();
    const failed = await get(dest).catch((e: Error) => e);
    expect(readFileSync(victim, "utf8")).toBe("abc");
    expect(failed).not.toBeInstanceOf(Error);
    expect([...readFileSync(dest)]).toEqual([4, 5, 6]);
  });

  it("never writes through a link planted at the state file", async () => {
    const dest = join(tempDir(), "out.bin");
    const victim = localFile("victim", savedState);
    symlinkSync(victim, join(dirname(dest), ".out.bin.la-part.json"));
    writeFileSync(join(dirname(dest), ".out.bin.la-part"), Buffer.alloc(3));
    route();
    await get(dest);
    expect(readFileSync(victim, "utf8")).toBe(savedState);
    expect([...readFileSync(dest)]).toEqual([4, 5, 6]);
  });
});

describe("a download's earlier files when an open fails for want of descriptors", () => {
  it("stops and keeps both files rather than starting over", async () => {
    const dest = join(tempDir(), "out.bin");
    const part = join(dirname(dest), ".out.bin.la-part");
    const state = `${part}.json`;
    const partial = JSON.stringify({ sha256, size: 3, chunk: 16 * 1024 * 1024, done: [0] });
    writeFileSync(state, partial);
    writeFileSync(part, bytes);
    exhausted.add(part);
    try {
      route();
      const err = (await get(dest).catch((e) => e)) as { code?: string };
      expect(err.code).toBe("EMFILE");
    } finally {
      exhausted.delete(part);
    }
    expect(readFileSync(state, "utf8")).toBe(partial);
    expect([...readFileSync(part)]).toEqual([4, 5, 6]);
  });
});
