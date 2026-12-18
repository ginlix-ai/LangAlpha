// A skill folder as a zip, read the way the server reads a folder on a computer for a
// person's upload (`download_folder`, and `validate_skill_archive` with `upload`), so a
// folder publishes the same from here as from the app. The writer is the least zip that
// carries it: deflated files, UTF-8 names, no directory entries, no ZIP64.
import { lstatSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { deflateRawSync } from "node:zlib";
import { CliError, Exit } from "./errors.js";

export interface ZipEntry {
  /** Relative, with forward slashes. */
  path: string;
  data: Uint8Array;
  /** Written as rwxr-xr-x instead of rw-r--r--. */
  executable?: boolean;
}

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    table[n] = c >>> 0;
  }
  return table;
})();

export function crc32(data: Uint8Array): number {
  let c = 0xffffffff;
  for (const byte of data) c = CRC_TABLE[(c ^ byte) & 0xff]! ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}

/** 1980-01-01 00:00, the earliest a zip can say: every archive of the same files is the same bytes. */
const DOS_TIME = 0;
const DOS_DATE = (0 << 9) | (1 << 5) | 1;
const UTF8_NAMES = 0x0800;
/** A regular file, rw-r--r--, as Unix writes it into the external attributes. */
const REGULAR_FILE = (0o100644 << 16) >>> 0;
const EXECUTABLE_FILE = (0o100755 << 16) >>> 0;
const MADE_BY_UNIX = (3 << 8) | 20;

/** The entries as one zip, in the order given. */
export function zip(entries: readonly ZipEntry[]): Uint8Array {
  const locals: Buffer[] = [];
  const centrals: Buffer[] = [];
  let offset = 0;
  for (const { path, data, executable } of entries) {
    const name = Buffer.from(path, "utf8");
    const deflated = deflateRawSync(data);
    // A file deflate cannot shrink is stored as it is.
    const [method, body] = deflated.length < data.length ? [8, deflated] : [0, Buffer.from(data)];
    const crc = crc32(data);
    const local = Buffer.alloc(30);
    local.writeUInt32LE(0x04034b50, 0);
    local.writeUInt16LE(20, 4);
    local.writeUInt16LE(UTF8_NAMES, 6);
    local.writeUInt16LE(method, 8);
    local.writeUInt16LE(DOS_TIME, 10);
    local.writeUInt16LE(DOS_DATE, 12);
    local.writeUInt32LE(crc, 14);
    local.writeUInt32LE(body.length, 18);
    local.writeUInt32LE(data.length, 22);
    local.writeUInt16LE(name.length, 26);
    local.writeUInt16LE(0, 28);
    const central = Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50, 0);
    central.writeUInt16LE(MADE_BY_UNIX, 4);
    central.writeUInt16LE(20, 6);
    central.writeUInt16LE(UTF8_NAMES, 8);
    central.writeUInt16LE(method, 10);
    central.writeUInt16LE(DOS_TIME, 12);
    central.writeUInt16LE(DOS_DATE, 14);
    central.writeUInt32LE(crc, 16);
    central.writeUInt32LE(body.length, 20);
    central.writeUInt32LE(data.length, 24);
    central.writeUInt16LE(name.length, 28);
    // Extra field, comment, disk number and internal attributes stay zero.
    central.writeUInt32LE(executable ? EXECUTABLE_FILE : REGULAR_FILE, 38);
    central.writeUInt32LE(offset, 42);
    locals.push(local, name, body);
    centrals.push(central, name);
    offset += local.length + name.length + body.length;
    if (offset > 0xffffffff) throw new CliError("The folder is too large for a zip without ZIP64", Exit.usage);
  }
  const directory = Buffer.concat(centrals);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt16LE(entries.length, 8);
  end.writeUInt16LE(entries.length, 10);
  end.writeUInt32LE(directory.length, 12);
  end.writeUInt32LE(offset, 16);
  return new Uint8Array(Buffer.concat([...locals, directory, end]));
}

// The server's caps on a skill (`user_skills/limits.py`), checked here so a folder over
// one is refused before it is sent; the server checks them again.
export const MAX_SKILL_FILES = 64;
export const MAX_SKILL_FILE_BYTES = 1024 * 1024;
export const MAX_SKILL_TOTAL_BYTES = 8 * 1024 * 1024;
/** SKILL.md is read into the agent's prompt. */
export const MAX_SKILL_MD_BYTES = 64 * 1024;
/** The zip as sent. */
export const MAX_SKILL_ARCHIVE_BYTES = 2 * 1024 * 1024;

const MiB = (bytes: number) => `${bytes / 1024 / 1024} MiB`;

/** What an upload leaves out, at any depth (the server's `_ignored` and `_not_uploaded`):
 *  hidden files and folders (an editor's or version control's state, a stray `.env`,
 *  macOS's `.DS_Store` and `._*`), installed dependencies, compiled Python, Finder's
 *  `__MACOSX`, and a file named `LICENSE.txt` (a folder of that name is kept). */
function leftOut(name: string, folder: boolean): boolean {
  return (
    name.startsWith(".") ||
    name === "node_modules" ||
    name === "__pycache__" ||
    name === "__MACOSX" ||
    (!folder && name === "LICENSE.txt")
  );
}

const refuse = (message: string) => new CliError(message, Exit.usage);

/** The files of the skill folder at `dir` an upload carries, sorted by path. A link
 *  anywhere in what is kept, or anything that is not a plain file, refuses the folder. */
export function skillFiles(dir: string): ZipEntry[] {
  const top = lstatSync(dir, { throwIfNoEntry: false });
  if (!top) throw refuse(`No folder at ${dir}`);
  if (top.isSymbolicLink()) throw refuse(`${dir} is a symbolic link; name the folder it points to`);
  if (!top.isDirectory()) throw refuse(`${dir} is not a folder`);
  const files: ZipEntry[] = [];
  let total = 0;
  const walk = (rel: string) => {
    const at = rel ? join(dir, rel) : dir;
    let names: string[];
    try {
      names = readdirSync(at);
    } catch (e) {
      throw refuse(`Cannot read the folder ${rel || dir}: ${e instanceof Error ? e.message : String(e)}`);
    }
    for (const name of names) {
      const path = rel ? `${rel}/${name}` : name;
      const st = lstatSync(join(dir, path));
      if (leftOut(name, st.isDirectory())) continue;
      if (st.isSymbolicLink()) throw refuse(`${path} in ${dir} is a symbolic link; a skill holds plain files only`);
      if (st.isDirectory()) {
        walk(path);
        continue;
      }
      if (!st.isFile()) throw refuse(`${path} in ${dir} is not a plain file`);
      if (st.size > MAX_SKILL_FILE_BYTES) throw refuse(`${path} is larger than ${MiB(MAX_SKILL_FILE_BYTES)}, a skill's limit for one file`);
      if (path === "SKILL.md" && st.size > MAX_SKILL_MD_BYTES)
        throw refuse(`SKILL.md is larger than ${MAX_SKILL_MD_BYTES / 1024} KiB, its limit, since the agent reads it whole; move detail into files beside it`);
      total += st.size;
      if (total > MAX_SKILL_TOTAL_BYTES) throw refuse(`${dir} holds more than ${MiB(MAX_SKILL_TOTAL_BYTES)}, a skill's limit`);
      files.push({ path, data: readFileSync(join(dir, path)), executable: (st.mode & 0o111) !== 0 });
      if (files.length > MAX_SKILL_FILES) throw refuse(`${dir} holds more than ${MAX_SKILL_FILES} files, a skill's limit`);
    }
  };
  walk("");
  if (!files.some((f) => f.path === "SKILL.md")) throw refuse(`${dir} has no SKILL.md at its top`);
  return files.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
}

/** The skill folder at `dir` as the zip an upload sends: its files at the archive's root. */
export function zipSkillFolder(dir: string): Uint8Array {
  const archive = zip(skillFiles(dir));
  if (archive.length > MAX_SKILL_ARCHIVE_BYTES)
    throw refuse(`${dir} zips to more than ${MiB(MAX_SKILL_ARCHIVE_BYTES)}, a skill's limit for its archive; leave out files it can do without`);
  return archive;
}
