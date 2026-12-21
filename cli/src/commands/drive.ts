import { createWriteStream, existsSync, mkdtempSync, readdirSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { pipeline } from "node:stream/promises";
import { CLI_NAME } from "../name.js";
import type { Flag } from "../args.js";
import { CliError, Exit, usage } from "../errors.js";
import { print, printable, table } from "../output.js";
import type { Parsed } from "../grammar.js";
import { command, type Command, type Ctx, type Row } from "./command.js";
import { base, by, destination, driveCommand, reword, type Entry, findSpace, type Memo, NOTE, noteOf, roomLeft, sh, SPACE, type Space, spaceFlag, spaceFlagFor, spacesOf, stat, threadOf, TO_SPACE, type Version, versionNote, when } from "./driveApi.js";
import { bytesOf, getFile, localName, maxUpload, putFile, refusalText } from "./driveTransfer.js";

interface TrashItem {
  trash_id: string;
  entry: Entry;
  entries: number;
  deleted_at: string;
}

/** The most trash items one answer lists (the route's own ceiling). */
const TRASH_LIST_MAX = 1000;

/** The usage line's first sentence: the organization's pool when the space shares one, else the space alone. */
function allowanceLine(u: Space["usage"]): string {
  if (u.pool_bytes != null && u.max_bytes != null) {
    return `This space holds ${bytesOf(u.bytes)}. All of the organization's spaces together use ${bytesOf(u.pool_bytes)} of its ${bytesOf(u.max_bytes)}.`;
  }
  return u.max_bytes == null ? `${bytesOf(u.bytes)} used.` : `${bytesOf(u.bytes)} of ${bytesOf(u.max_bytes)} used.`;
}

const REV: Flag = { type: "int", value: "N", help: "an older version of the file, its number from `drive history`" };

const entryRow = (e: Entry, name: "name" | "path") => ({
  [name]: e.kind === "folder" ? `${e[name]}/` : e[name],
  kind: e.kind,
  size: bytesOf(e.size),
  modified: when(e.modified_at),
  by: by(e.modified_by),
  memo: e.memo?.marked ? (e.memo.status ?? "memo") : "",
});

/** A move's or copy's refusal in the words of the existing ones where they fit; the server's own otherwise.
 *  With no room in another space, it names that space: removing files from the source's frees nothing there,
 *  and what a member removes from a shared one is the user's to say. */
const spaceRefusal = (e: unknown, there?: { toFolder: string }) =>
  reword(e, (r) => {
    if (r !== "over_quota" && r !== "too_many_entries") return undefined;
    if (!there || there.toFolder === "personal") return refusalText(r);
    return r === "over_quota"
      ? `${there.toFolder} has no room for it, and may share its storage with the organization's other spaces. Tell the user; room comes back when files there are deleted.`
      : `${there.toFolder} holds as many files and folders as it may, counting its trash. Tell the user.`;
  });

/** How `mv` and `cp` read `<to>`: ending in `/`, or a space's folder alone (empty once its mount path is
 *  read), it is the folder to put the entry in under the name it has. It runs before the operands bind,
 *  where an empty `<to>` would be refused as missing. */
function intoFolder(parsed: Parsed): Parsed {
  const [from, to, ...rest] = parsed.operands;
  if (from === undefined || to === undefined || (to !== "" && !to.endsWith("/"))) return parsed;
  return { ...parsed, operands: [from, to + from.replace(/\/+$/, "").split("/").pop(), ...rest] };
}

/** `mv` or `cp`: ``route`` asked to put `<from>` at `<to>`, in another space when `--to-space` or `<to>` names one. */
async function moveOrCopy(ctx: Ctx<"space" | "to-space", "from" | "to">, route: "move" | "copy") {
  const there = await destination(ctx);
  const from = ctx.args.op("from");
  // A move to another space has a route of its own: a server without it refuses, where `move` would ignore `to_space` and rename in place.
  const path = there && route === "move" ? "move-between" : route;
  const entry = await ctx.api
    .json<Entry & { trash_id?: string | null }>("POST", `${base(ctx)}/${path}`, {
      body: { from, to: ctx.args.op("to"), ...(there && { to_space: there.to }) },
    })
    .catch((e) => {
      throw spaceRefusal(e, there);
    });
  return { there, from, entry };
}

function fileOnly(e: Entry, verb: string): void {
  if (e.kind === "folder") throw new CliError(`${e.path} is a folder; ${verb} takes a file`, Exit.usage);
}

/** Standard input spooled to a file, so a pipe of any size is sent as a file is. */
async function spoolStdin(dir: string): Promise<string> {
  const file = join(dir, "stdin");
  await pipeline(process.stdin, createWriteStream(file));
  return file;
}

/** Every file under ``dir`` with its path relative to it, in a fixed order. */
function filesUnder(dir: string, rel = ""): string[] {
  const found: string[] = [];
  for (const e of readdirSync(join(dir, rel), { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    const at = rel ? `${rel}/${e.name}` : e.name;
    if (e.isDirectory()) found.push(...filesUnder(dir, at));
    else if (e.isFile()) found.push(at);
  }
  return found;
}

export const drive: Command[] = [
  driveCommand({
    words: ["drive", "ls"],
    summary: "list a Drive folder (the root when no path is given); use -r for everything under it",
    operands: ["path?"],
    flags: {
      recursive: { type: "bool", short: "r", help: "list everything under the folder, not just its children" },
      space: SPACE,
    },
    async run(ctx) {
      const { args, json } = ctx;
      const recursive = args.has("recursive");
      const { entries } = await ctx.api.json<{ entries: Entry[] }>("GET", `${base(ctx)}/entries`, {
        query: { path: args.opt("path") ?? "", recursive: recursive || undefined },
      });
      const name = recursive ? "path" : "name";
      const columns = [name, "kind", "size", "modified", "by"];
      if (entries.some((e) => e.memo?.marked)) columns.push("memo");
      print(json, entries, () => table(entries.map((e) => entryRow(e, name)) as Row[], columns));
    },
  }),
  driveCommand({
    words: ["drive", "cat"],
    summary: "print a text file from the Drive; a binary file is refused, use `drive get` for it",
    operands: ["path"],
    flags: { rev: REV, space: SPACE },
    async run(ctx) {
      const path = ctx.args.op("path");
      const entry = await stat(ctx, path);
      fileOnly(entry, "cat");
      const rev = ctx.args.int("rev");
      // The entry describes the current version; an older one is judged by its own record in the
      // history, or by its bytes when the server's answer does not say.
      let known = rev === undefined ? entry.is_text : undefined;
      if (rev !== undefined) {
        const { versions } = await ctx.api.json<{ versions: Version[] }>("GET", `${base(ctx)}/versions`, { query: { path } });
        known = versions.find((v) => v.seq === rev)?.is_text;
      }
      if (known === false) {
        throw new CliError(`${entry.path} is a binary file; download it with: ${CLI_NAME} drive get ${sh(entry.path)}${spaceFlag(ctx)}`);
      }
      const bytes = await ctx.api.bytes("GET", `${base(ctx)}/content`, { query: { path, seq: rev } });
      if (!(rev !== undefined && known === true) && bytes.includes(0)) {
        throw new CliError(`${entry.path} is a binary file; download it with: ${CLI_NAME} drive get ${sh(entry.path)}${spaceFlag(ctx)}`);
      }
      // An escape sequence in a file anyone with Drive access can write must
      // not reach a terminal; a pipe gets the bytes as they are.
      if (process.stdout.isTTY) process.stdout.write(printable(Buffer.from(bytes).toString("utf8")));
      else process.stdout.write(bytes);
    },
  }),
  driveCommand({
    words: ["drive", "get"],
    summary: "download a Drive file's bytes to a local file (default: its name here); use for binary files",
    operands: ["path"],
    flags: {
      output: { type: "string", short: "o", value: "FILE", help: "where to write it (default: the file's name, in this directory)" },
      rev: REV,
      force: { type: "bool", help: "overwrite the local file if it exists (a link there is replaced, not followed)" },
      space: SPACE,
    },
    async run(ctx) {
      const path = ctx.args.op("path");
      const entry = await stat(ctx, path);
      fileOnly(entry, "get");
      const done = await getFile({
        api: ctx.api,
        base: base(ctx),
        path,
        rev: ctx.args.int("rev"),
        out: ctx.args.str("output") ?? localName(basename(entry.path)),
        force: ctx.args.has("force"),
        quiet: ctx.json,
      });
      print(ctx.json, done, () => `Saved ${entry.path} to ${done.output} (${bytesOf(done.size)}).`);
    },
  }),
  driveCommand({
    words: ["drive", "put"],
    summary: "upload a local file, or every file under a folder, to a Drive path; any size, and run again to continue an interrupted upload; FILE - reads stdin",
    operands: ["file", "path"],
    flags: {
      note: NOTE,
      new: { type: "bool", help: "fail if the path already exists" },
      "if-match": { type: "string", value: "SHA256", help: "fail if the file changed since this content hash (sha256 in `ls --json`)" },
      space: SPACE,
    },
    async run(ctx) {
      const { args, json } = ctx;
      const file = args.op("file");
      const dest = args.op("path");
      const ifMatch = args.str("if-match");
      const note = noteOf(args.str("note"));
      if (args.has("new") && ifMatch !== undefined) throw usage("Pass --new or --if-match, not both");
      const spool = file === "-" ? mkdtempSync(join(tmpdir(), "la-drive-")) : undefined;
      try {
        const source = spool ? await spoolStdin(spool) : file;
        if (!existsSync(source)) throw new CliError(`No such file: ${file}`, Exit.notFound);
        const folder = statSync(source).isDirectory();
        if (folder && ifMatch !== undefined) throw usage("--if-match names one file's hash; it does not apply to a folder");
        if (!folder && !statSync(source).isFile()) throw usage(`${file} is not a file`);
        const limit = await maxUpload(ctx.api, args.str("space"));
        const sends = folder
          ? filesUnder(source).map((rel) => ({ from: join(source, rel), to: `${dest.replace(/\/+$/, "")}/${rel}` }))
          : [{ from: source, to: dest }];
        if (folder && sends.length === 0) throw usage(`${file} holds no files`);
        const saved: Entry[] = [];
        for (const one of sends) {
          const entry = await putFile({
            api: ctx.api,
            base: base(ctx),
            file: one.from,
            size: statSync(one.from).size,
            path: one.to,
            note,
            ifMatch,
            ifNone: args.has("new"),
            limit,
            quiet: json,
          }).catch((e) => {
            // A folder's refusal says which file it was about.
            throw folder && e instanceof CliError ? new CliError(`${one.to}: ${e.message}`, e.code, e) : e;
          });
          saved.push(entry);
          if (!json) print(false, entry, () => `Saved ${entry.path} (version ${entry.version}, ${bytesOf(entry.size)}).`);
        }
        if (json) print(true, folder ? saved : saved[0], () => "");
      } finally {
        if (spool) rmSync(spool, { recursive: true, force: true });
      }
    },
  }),
  driveCommand({
    words: ["drive", "mkdir"],
    summary: "create a Drive folder, with any folders above it",
    operands: ["path"],
    flags: { space: SPACE },
    async run(ctx) {
      const entry = await ctx.api.json<Entry>("POST", `${base(ctx)}/folders`, { body: { path: ctx.args.op("path") } });
      print(ctx.json, entry, () => `Created ${entry.path}/.`);
    },
  }),
  driveCommand({
    words: ["drive", "mv"],
    summary: "rename or move a Drive file, or a folder with everything in it, in a space or to another",
    operands: ["from", "to"],
    flags: { space: SPACE, "to-space": TO_SPACE },
    prepare: intoFolder,
    async run(ctx) {
      const { there, from, entry } = await moveOrCopy(ctx, "move");
      print(ctx.json, entry, () => {
        if (!there) return `Moved ${from} to ${entry.path}.`;
        const restore = entry.trash_id
          ? ` The original, with its earlier versions, is in the trash of ${there.fromFolder}; restore it with \`${CLI_NAME} drive trash restore ${entry.trash_id}${spaceFlagFor(there.fromFolder)}\`.`
          : "";
        return `Moved ${from} to ${entry.path} in ${there.toFolder}.${restore}`;
      });
    },
  }),
  driveCommand({
    words: ["drive", "cp"],
    summary: "copy a Drive file, or a folder with everything in it, to a path in a space or another; never over a file",
    operands: ["from", "to"],
    flags: { space: SPACE, "to-space": TO_SPACE },
    prepare: intoFolder,
    async run(ctx) {
      const { there, from, entry } = await moveOrCopy(ctx, "copy");
      print(ctx.json, entry, () => `Copied ${from} to ${entry.path}${there ? ` in ${there.toFolder}` : ""}.`);
    },
  }),
  driveCommand({
    words: ["drive", "rm"],
    summary: "move a Drive file or folder to the trash (kept 14 days; undo with `drive trash restore`)",
    operands: ["path"],
    flags: { space: SPACE },
    async run(ctx) {
      const path = ctx.args.op("path");
      const { trash_id } = await ctx.api.json<{ trash_id: string }>("POST", `${base(ctx)}/trash`, { body: { path } });
      print(ctx.json, { trash_id }, () => `Moved ${path} to the trash. Undo: ${CLI_NAME} drive trash restore ${trash_id}${spaceFlag(ctx)}`);
    },
  }),
  driveCommand({
    words: ["drive", "history", "clear"],
    summary: "delete a file's earlier versions for good, keeping its current content; frees the room they take",
    operands: ["path"],
    flags: {
      before: { type: "int", value: "N", help: "drop only the versions older than version N" },
      space: SPACE,
    },
    async run(ctx) {
      const path = ctx.args.op("path");
      const cleared = await ctx.api.json<{ dropped: number; freed_bytes: number }>("POST", `${base(ctx)}/versions/clear`, {
        body: { path, before: ctx.args.int("before") },
      });
      print(ctx.json, cleared, () =>
        cleared.dropped === 0
          ? `${path} had no earlier versions to drop.`
          : `Dropped ${cleared.dropped} earlier version${cleared.dropped === 1 ? "" : "s"} of ${path}, freeing ${bytesOf(cleared.freed_bytes)}.`,
      );
    },
  }),
  driveCommand({
    words: ["drive", "history"],
    summary: "list a file's versions, newest first; a file keeps its last earlier copy for 7 days, a memo keeps every version",
    operands: ["path"],
    flags: { space: SPACE },
    async run(ctx) {
      const path = ctx.args.op("path");
      const listing = await ctx.api.json<{
        versions: Version[];
        memo: Memo | null;
        history_bytes: number;
        too_large_for_history?: boolean;
      }>(
        "GET",
        `${base(ctx)}/versions`,
        { query: { path } },
      );
      // Whatever the server lists is shown: a memo keeps every version, a plain file at most a few for the week after the one-copy rule began.
      // The closing line depends on whether the file ever was a memo (a former one keeps its record).
      const memo = listing.memo != null;
      const { versions } = listing;
      const rows = versions.map((v, i) => ({
        version: v.seq,
        when: when(v.created_at),
        who: by(v.actor),
        thread: threadOf(v.actor),
        size: bytesOf(v.size),
        goes: i === 0 ? "current" : v.expires_at ? when(v.expires_at) : "kept",
        note: versionNote(v),
      }));
      print(ctx.json, listing, () => {
        const lines = [table(rows, ["version", "when", "who", "thread", "size", "goes", "note"])];
        if (listing.too_large_for_history) {
          lines.push(`${path} is too large to keep earlier versions: saving over it replaces it.`);
        } else if (memo) {
          lines.push(`Who changed what and why: ${CLI_NAME} drive record ${sh(path)}${spaceFlag(ctx)}`);
        } else {
          lines.push(`${path} keeps one earlier copy, for 7 days after a save. To keep every version, mark it as a memo: ${CLI_NAME} drive memo mark ${sh(path)}${spaceFlag(ctx)}`);
        }
        return lines.join("\n");
      });
    },
  }),
  driveCommand({
    words: ["drive", "usage"],
    summary: "show how much of the Drive's space is used; the trash is shown apart and does not count",
    flags: { space: SPACE },
    async run(ctx) {
      const space = await findSpace(ctx.api, ctx.args.str("space"));
      const u = space.usage;
      print(ctx.json, space, () =>
        [
          allowanceLine(u),
          `${u.entries} of ${u.max_entries} files and folders, the trash's included.`,
          `The trash holds ${bytesOf(u.trash_bytes ?? 0)}, which does not count toward the space; ` +
            `it keeps items ${space.trash_days} days, and the oldest go early if it grows past the space.`,
        ].join("\n"),
      );
    },
  }),
  command({
    words: ["drive", "spaces"],
    summary: "list the Drive spaces you reach, knowledge bases (read-only) included; pass a folder to --space (files sit under .agents/drive/<folder>/)",
    async run(ctx) {
      const spaces = await spacesOf(ctx.api);
      const rows = spaces.map((s) => ({
        folder: s.folder,
        name: s.name,
        kind: s.kind,
        access: s.read_only ? (s.purpose === "knowledge" ? "read-only (knowledge base)" : "read-only") : "",
        used: bytesOf(s.usage.bytes),
        left: bytesOf(roomLeft(s.usage)),
      }));
      print(ctx.json, spaces, () => table(rows, spaces.some((s) => s.read_only) ? ["folder", "name", "kind", "access", "used", "left"] : ["folder", "name", "kind", "used", "left"]));
    },
  }),
  driveCommand({
    words: ["drive", "restore"],
    summary: "make an older version the file's current content (recorded as a new version)",
    operands: ["path"],
    flags: {
      rev: { ...REV, required: true },
      note: NOTE,
      space: SPACE,
    },
    async run(ctx) {
      const entry = await stat(ctx, ctx.args.op("path"));
      fileOnly(entry, "restore");
      const seq = ctx.args.int("rev")!;
      const restored = await ctx.api.json<Entry>("POST", `${base(ctx)}/versions/restore`, {
        body: { id: entry.id, seq, note: noteOf(ctx.args.str("note")) },
      });
      print(ctx.json, restored, () => `Restored ${restored.path} to version ${seq} (now version ${restored.version}).`);
    },
  }),
  driveCommand({
    words: ["drive", "trash", "restore"],
    summary: "put a trashed file or folder back, by the id `drive trash` shows",
    operands: ["trash_id"],
    flags: { space: SPACE },
    async run(ctx) {
      const { entries } = await ctx.api.json<{ entries: Entry[] }>("POST", `${base(ctx)}/trash/restore`, {
        body: { trash_id: ctx.args.op("trash_id") },
      });
      print(ctx.json, entries, () => {
        const top = entries.reduce<Entry | undefined>((a, e) => (!a || e.path.length < a.path.length ? e : a), undefined);
        return `Restored ${top?.path ?? "nothing"}${entries.length > 1 ? ` and ${entries.length - 1} more` : ""}.`;
      });
    },
  }),
  driveCommand({
    words: ["drive", "trash"],
    summary: "list what is in the Drive trash, with the id to restore it by",
    flags: { space: SPACE },
    async run(ctx) {
      const { items, more } = await ctx.api.json<{ items: TrashItem[]; more?: boolean }>("GET", `${base(ctx)}/trash`, {
        query: { limit: TRASH_LIST_MAX },
      });
      if (more) {
        process.stderr.write(`The trash holds more than these ${items.length} items; older ones are not listed.\n`);
      }
      const rows = items.map((t) => ({
        trash_id: t.trash_id,
        path: t.entry.kind === "folder" ? `${t.entry.path}/` : t.entry.path,
        kind: t.entry.kind,
        entries: t.entries,
        deleted: when(t.deleted_at),
      }));
      print(ctx.json, items, () => table(rows, ["trash_id", "path", "kind", "entries", "deleted"]));
    },
  }),
];
