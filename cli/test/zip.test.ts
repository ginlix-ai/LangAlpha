import { randomBytes } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inflateRawSync } from "node:zlib";
import { afterEach, describe, expect, it } from "vitest";
import { CliError, Exit } from "../src/errors.js";
import { crc32, MAX_SKILL_FILE_BYTES, MAX_SKILL_FILES, MAX_SKILL_MD_BYTES, skillFiles, zip, zipSkillFolder } from "../src/zip.js";

/** The paths every reader of an upload judges alike, with the verdict each must reach. */
const UPLOAD_PATHS: { path: string; kept: boolean }[] = JSON.parse(
  readFileSync(new URL("../../tests/fixtures/skill_upload_paths.json", import.meta.url), "utf8"),
).paths;

/** Every entry of a zip, read from its central directory, with its CRC and flags as written. */
function unzip(bytes: Uint8Array): { path: string; data: Buffer; crc: number; flags: number; mode: number }[] {
  const b = Buffer.from(bytes);
  const end = b.length - 22;
  expect(b.readUInt32LE(end)).toBe(0x06054b50);
  const count = b.readUInt16LE(end + 10);
  let at = b.readUInt32LE(end + 16);
  const out = [];
  for (let i = 0; i < count; i++) {
    expect(b.readUInt32LE(at)).toBe(0x02014b50);
    const flags = b.readUInt16LE(at + 8);
    const method = b.readUInt16LE(at + 10);
    const crc = b.readUInt32LE(at + 16);
    const size = b.readUInt32LE(at + 20);
    const nameLength = b.readUInt16LE(at + 28);
    const mode = b.readUInt32LE(at + 38) >>> 16;
    const local = b.readUInt32LE(at + 42);
    const path = b.subarray(at + 46, at + 46 + nameLength).toString("utf8");
    expect(b.readUInt32LE(local)).toBe(0x04034b50);
    const start = local + 30 + b.readUInt16LE(local + 26) + b.readUInt16LE(local + 28);
    const body = b.subarray(start, start + size);
    out.push({ path, data: method === 8 ? inflateRawSync(body) : Buffer.from(body), crc, flags, mode });
    at += 46 + nameLength;
  }
  return out;
}

const scratch: string[] = [];
afterEach(() => {
  for (const dir of scratch.splice(0)) rmSync(dir, { recursive: true, force: true });
});

/** A folder holding `files`, each path relative to it. */
function folder(files: Record<string, string>): string {
  const dir = mkdtempSync(join(tmpdir(), "skill-"));
  scratch.push(dir);
  for (const [path, content] of Object.entries(files)) {
    mkdirSync(join(dir, path, ".."), { recursive: true });
    writeFileSync(join(dir, path), content);
  }
  return dir;
}

const refusal = (dir: string) => {
  try {
    zipSkillFolder(dir);
  } catch (e) {
    expect(e).toBeInstanceOf(CliError);
    expect((e as CliError).code).toBe(Exit.usage);
    return (e as CliError).message;
  }
  throw new Error("the folder was not refused");
};

describe("zip", () => {
  it("computes the standard CRC-32", () => {
    expect(crc32(Buffer.from("123456789"))).toBe(0xcbf43926);
    expect(crc32(new Uint8Array())).toBe(0);
  });

  it("round-trips names and bytes, deflated or stored, with UTF-8 names and regular-file modes", () => {
    const text = Buffer.from("# Skill\n".repeat(200));
    const random = Buffer.from(Array.from({ length: 64 }, (_, i) => (i * 97 + 13) % 256));
    const entries = [
      { path: "SKILL.md", data: text },
      { path: "scripts/数据.py", data: Buffer.from("print('hi')\n") },
      { path: "t/x.bin", data: random },
      { path: "empty.txt", data: Buffer.alloc(0) },
    ];
    const read = unzip(zip(entries));
    expect(read.map((e) => e.path)).toEqual(entries.map((e) => e.path));
    read.forEach((e, i) => {
      expect(e.data).toEqual(Buffer.from(entries[i]!.data));
      expect(e.crc).toBe(crc32(entries[i]!.data));
      expect(e.flags & 0x0800).toBe(0x0800);
      expect(e.mode).toBe(0o100644);
    });
  });

  it("marks an executable entry 0755 and leaves the others exactly as before", () => {
    const entries = [{ path: "a.md", data: Buffer.from("a") }, { path: "run.sh", data: Buffer.from("#!/bin/sh\n") }];
    const read = unzip(zip(entries.map((e) => (e.path === "run.sh" ? { ...e, executable: true } : e))));
    expect(read.map((e) => e.mode)).toEqual([0o100644, 0o100755]);
    expect(Buffer.from(zip(entries.map((e) => ({ ...e, executable: false }))))).toEqual(Buffer.from(zip(entries)));
  });

  it("writes the same bytes for the same files", () => {
    const dir = folder({ "SKILL.md": "---\nname: dcf\n---\n", "b.md": "b", "a/c.md": "c" });
    expect(Buffer.from(zipSkillFolder(dir))).toEqual(Buffer.from(zipSkillFolder(dir)));
  });
});

describe("a skill folder", () => {
  it("keeps and leaves out the paths the server's upload does (tests/fixtures/skill_upload_paths.json)", () => {
    const dir = folder(Object.fromEntries(UPLOAD_PATHS.map(({ path }) => [path, path])));
    // A link inside what an upload leaves out is no reason to refuse the folder.
    symlinkSync("pkg/index.js", join(dir, "node_modules", "bin"));
    const read = unzip(zipSkillFolder(dir));
    const kept = UPLOAD_PATHS.filter((c) => c.kept).map((c) => c.path).sort();
    expect(read.map((e) => e.path)).toEqual(kept);
    expect(read.find((e) => e.path === "scripts/run.py")!.data.toString()).toBe("scripts/run.py");
  });

  it("is refused whole for a symbolic link, naming it", () => {
    const dir = folder({ "SKILL.md": "x", "refs/a.md": "a" });
    symlinkSync("a.md", join(dir, "refs", "b.md"));
    expect(refusal(dir)).toContain("refs/b.md");
    const linkedDir = folder({ "SKILL.md": "x", "real/a.md": "a" });
    symlinkSync("real", join(linkedDir, "alias"));
    expect(refusal(linkedDir)).toContain("alias");
  });

  it("is refused when it is itself a link", () => {
    const dir = folder({ "SKILL.md": "x" });
    const parent = mkdtempSync(join(tmpdir(), "skill-link-"));
    scratch.push(parent);
    symlinkSync(dir, join(parent, "skill"));
    expect(refusal(join(parent, "skill"))).toContain("symbolic link");
  });

  it("needs a SKILL.md at its top", () => {
    expect(refusal(folder({ "inner/SKILL.md": "x", "README.md": "r" }))).toContain("no SKILL.md");
    expect(refusal(folder({ "skill.md": "x" }))).toContain("no SKILL.md");
  });

  it("is refused past the file count, and when it is missing", () => {
    const files: Record<string, string> = { "SKILL.md": "x" };
    for (let i = 0; i < MAX_SKILL_FILES; i++) files[`refs/${i}.md`] = "r";
    expect(refusal(folder(files))).toContain(`more than ${MAX_SKILL_FILES} files`);
    expect(refusal(join(tmpdir(), "no-such-skill-folder-here"))).toContain("No folder");
  });

  it("is refused for a SKILL.md over its limit, which only the top one has", () => {
    const big = "x".repeat(MAX_SKILL_MD_BYTES + 1);
    expect(refusal(folder({ "SKILL.md": big }))).toContain("SKILL.md is larger than 64 KiB");
    expect(skillFiles(folder({ "SKILL.md": "s", "inner/SKILL.md": big })).map((f) => f.path)).toEqual(["SKILL.md", "inner/SKILL.md"]);
  });

  it("is refused when its zip passes the archive limit, though every file is under its own", () => {
    // Random bytes do not deflate: three files of 1 MiB zip to about 3 MiB, over the 2 MiB an upload takes.
    const dir = folder({ "SKILL.md": "s" });
    for (const name of ["a.bin", "b.bin", "c.bin"]) writeFileSync(join(dir, name), randomBytes(MAX_SKILL_FILE_BYTES));
    expect(skillFiles(dir)).toHaveLength(4);
    expect(refusal(dir)).toContain("zips to more than 2 MiB");
    // The same sizes in text that deflates pass: the limit is the archive's, not its files'.
    const under = folder({ "SKILL.md": "s", "a.txt": "a".repeat(MAX_SKILL_FILE_BYTES), "b.txt": "b".repeat(MAX_SKILL_FILE_BYTES), "c.txt": "c".repeat(MAX_SKILL_FILE_BYTES) });
    expect(zipSkillFolder(under).length).toBeLessThan(64 * 1024);
  });

  it("carries a file's executable bit into its entry", () => {
    const dir = folder({ "SKILL.md": "s", "run.sh": "#!/bin/sh\n", "plain.md": "p" });
    chmodSync(join(dir, "run.sh"), 0o755);
    expect(skillFiles(dir).map((f) => [f.path, f.executable])).toEqual([["SKILL.md", false], ["plain.md", false], ["run.sh", true]]);
    expect(unzip(zipSkillFolder(dir)).map((e) => e.mode)).toEqual([0o100644, 0o100644, 0o100755]);
  });

  it("is a sorted list of its files", () => {
    const dir = folder({ "SKILL.md": "s", "z.md": "z", "a/b.md": "b" });
    expect(skillFiles(dir).map((f) => f.path)).toEqual(["SKILL.md", "a/b.md", "z.md"]);
  });
});
