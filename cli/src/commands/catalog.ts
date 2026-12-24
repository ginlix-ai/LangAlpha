// `la catalog`: the organization's skill catalog, read-only. Its writes (publishing, making a
// version live, the audience, maintainers) are `la admin catalog`, which the server holds for the
// user's OK in the app when a computer's token sends them.
import { chmodSync, mkdirSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { dirname, resolve, sep } from "node:path";
import { CLI_NAME } from "../name.js";
import { CliError, Exit } from "../errors.js";
import { p } from "../http.js";
import { print, table } from "../output.js";
import { audienceOf, CATALOG, catalogPage, type Detail, itemNamed, versionOf } from "./catalogApi.js";
import { command, type Command } from "./command.js";
import { when } from "./driveApi.js";

const SKILL_NAME = /^[a-z0-9]+(-[a-z0-9]+)*$/;

type Omitted = "binary" | "too_large" | "cap";

/** Why a file of a diff has no text, as `la catalog diff` says it. */
const OMITTED: Record<Omitted, string> = {
  binary: "binary",
  too_large: `too large to compare; fetch both with \`${CLI_NAME} catalog get\``,
  cap: `left out: the diff passed its size limit; compare this file alone with \`${CLI_NAME} catalog get\``,
};
const MODE = { "+x": "now executable", "-x": "no longer executable" } as const;

/** A top-level `name` key, quoted or not, at the start of a line. */
const NAME_ENTRY = /^(["']?)name\1[ \t]*:(?=[ \t\r\n]|$)/;
/** A top-level key, quoted or plain, and its colon. */
const ENTRY = /^(?:"(?:[^"\\]|\\.)*"|'(?:[^']|'')*'|[^\s#'"{[][^:]*?)[ \t]*:(?=[ \t\r\n]|$)/;
/** A quoted value that closes on its own line, then at most a comment. */
const CLOSED = /^(?:'(?:[^']|'')*'|"(?:[^"\\]|\\.)*")[ \t]*(?:#.*)?$/;
/** A name YAML would read as a number, a boolean or null rather than a string. */
const NOT_A_STRING = /^(?:[0-9]+|0x[0-9a-f]+|0b[01]+|0o[0-7]+|y|n|yes|no|on|off|true|false|null)$/;

/** `skill` (SKILL.md's text) with the frontmatter `name` set to `name`, every other byte as it was:
 *  the one top-level `name:` line, with the indented lines that continue its value (a block scalar),
 *  becomes `name: <name>`. The server renames an edited copy by the same rule. Returns null when
 *  there is no frontmatter, or no single such line in it: a `{...}` flow mapping, an indented
 *  mapping, a repeated key, an escaped quoted key or a quoted value that runs onto the next line (its lines are not keys,
 *  and with no YAML parser here the one way to be sure is to leave them alone). */
export function renameSkill(skill: string, name: string): string | null {
  const open = /^---[ \t]*\r?\n/.exec(skill);
  if (!open) return null;
  const close = /^---[ \t]*\r?$/m.exec(skill.slice(open[0].length));
  if (!close) return null;
  const start = open[0].length;
  const lines = skill.slice(start, start + close.index).split(/(?<=\n)/);
  if (lines.find((l) => l.trim() && !l.trimStart().startsWith("#"))?.trimStart().startsWith("{")) return null;
  for (const l of lines) {
    const key = ENTRY.exec(l);
    // An escaped key (`"na\u006de"`) can decode to `name` unseen.
    if (key?.[0].startsWith('"') && key[0].includes("\\")) return null;
    const value = key ? l.slice(key[0].length).trim() : "";
    if (/^["']/.test(value) && !CLOSED.test(value)) return null;
  }
  const at = lines.flatMap((l, i) => (NAME_ENTRY.test(l) ? [i] : []));
  if (at.length !== 1) return null;
  const i = at[0]!;
  let end = i + 1;
  for (let j = end; j < lines.length; j++) {
    if (!lines[j]!.trim()) continue;
    if (!/^[ \t]/.test(lines[j]!)) break;
    end = j + 1;
  }
  const last = lines[end - 1]!;
  const eol = last.slice(last.replace(/\r?\n$/, "").length);
  const entry = `name: ${NOT_A_STRING.test(name) ? `'${name}'` : name}${eol}`;
  return skill.slice(0, start) + [...lines.slice(0, i), entry, ...lines.slice(end)].join("") + skill.slice(start + close.index);
}

export const catalog: Command[] = [
  command({
    words: ["catalog", "list"],
    summary: "list the skills in the organization's catalog you can see: live version, audience, whether you maintain it and whether it reaches you",
    async run({ api, json }) {
      const out = await catalogPage(api);
      const rows = out.items.map((i) => ({
        name: i.name,
        live: i.live_version === null ? "not live" : `v${i.live_version}`,
        audience: audienceOf(i.audience),
        role: i.maintainer ? "maintainer" : "",
        reaches_you: i.reaches_me ? "yes" : "no",
      }));
      print(json, out, () => table(rows, ["name", "live", "audience", "role", "reaches_you"]));
    },
  }),
  command({
    words: ["catalog", "show"],
    summary: "show a catalog skill: its versions newest first with notes and live or draft markers, its maintainers and its audience",
    operands: ["name"],
    async run({ api, args, json }) {
      const { item_id } = await itemNamed(api, args.op("name"));
      const d = await api.json<Detail>("GET", CATALOG + p`/items/${item_id}`);
      const rows = [...d.versions]
        .sort((a, b) => b.version - a.version)
        .map((v) => ({
          version: `v${v.version}`,
          state: v.live ? "live" : v.draft ? "draft" : "",
          published: when(v.published_at),
          by: v.publisher_name ?? "a colleague",
          note: v.note,
        }));
      print(json, d, () =>
        [
          `${d.name}: ${d.description}`,
          `audience: ${audienceOf(d.audience)}`,
          `maintainers: ${d.maintainers.map((m) => m.name ?? m.email ?? m.user_id).join(", ") || "(none)"}`,
          "",
          table(rows, ["version", "state", "published", "by", "note"]),
        ].join("\n"),
      );
    },
  }),
  command({
    words: ["catalog", "get"],
    summary:
      "write a version of a catalog skill (every file: SKILL.md, scripts, references) into a folder, to read, diff or change it; the live version unless you name one",
    operands: ["name", "version?"],
    flags: {
      to: { type: "string", value: "DIR", help: "the folder to write it into, which must be new or empty (default: the skill's name, in this directory)" },
      as: { type: "string", value: "NAME", help: "save it as a skill of this name: rewrites `name:` in SKILL.md, to fork it" },
    },
    async run({ api, args, json }) {
      const as = args.str("as");
      if (as !== undefined && (as.length > 64 || !SKILL_NAME.test(as)))
        throw new CliError(
          `${as} is not a skill name: use 1 to 64 lowercase letters, digits and single hyphens, not starting or ending with a hyphen`,
          Exit.usage,
        );
      const item = await itemNamed(api, args.op("name"));
      const version = args.opt("version") === undefined ? (item.live_version ?? item.last_version) : versionOf(args.opt("version")!);
      const dir = resolve(args.str("to") ?? as ?? item.name);
      if (statSync(dir, { throwIfNoEntry: false }) && readdirSync(dir).length > 0)
        throw new CliError(`${dir} is not empty; name a new folder with --to`, Exit.usage);
      const { files } = await api.json<{ files: { path: string; content: string; executable?: boolean }[] }>(
        "GET",
        CATALOG + p`/items/${item.item_id}/versions/${String(version)}/files`,
      );
      // Every path is checked before anything is written, so a bad one leaves no half-written folder.
      const writes = files.map((f) => {
        const path = resolve(dir, f.path);
        if (!path.startsWith(dir + sep)) throw new CliError(`The server names a path outside the folder: ${f.path}`, Exit.error);
        let bytes = Buffer.from(f.content, "base64");
        if (as !== undefined && f.path === "SKILL.md") {
          const renamed = renameSkill(bytes.toString("utf8"), as);
          if (renamed === null) throw new CliError(
              `${item.name}'s SKILL.md has no single top-level \`name:\` line in its frontmatter to rename (a \`{...}\` mapping is not rewritten); get it without --as and set the name by hand`,
              Exit.usage,
            );
          bytes = Buffer.from(renamed, "utf8");
        }
        return { path, bytes, executable: f.executable === true };
      });
      if (as !== undefined && !files.some((f) => f.path === "SKILL.md"))
        throw new CliError(`${item.name} has no SKILL.md to rename`, Exit.usage);
      for (const { path, bytes, executable } of writes) {
        mkdirSync(dirname(path), { recursive: true });
        writeFileSync(path, bytes);
        if (executable) chmodSync(path, 0o755);
      }
      const out = { name: item.name, version, ...(as !== undefined ? { as } : {}), folder: dir, files: files.map((f) => f.path) };
      print(
        json,
        out,
        () => `Wrote ${item.name} v${version}${as !== undefined ? ` as ${as}` : ""} (${files.length} file${files.length === 1 ? "" : "s"}) to ${dir}`,
      );
    },
  }),
  command({
    words: ["catalog", "diff"],
    summary: "show what changed in a catalog skill between two versions, file by file; the second defaults to the draft, else the live version",
    operands: ["name", "from", "to?"],
    async run({ api, args, json }) {
      const { item_id } = await itemNamed(api, args.op("name"));
      const query: Record<string, string> = { from: String(versionOf(args.op("from"))) };
      if (args.opt("to") !== undefined) query.to = String(versionOf(args.opt("to")!));
      const d = await api.json<{
        from_version: number;
        to_version: number;
        truncated: boolean;
        files: { path: string; change: string; diff: string | null; omitted: Omitted | null; mode: "+x" | "-x" | null }[];
      }>("GET", CATALOG + p`/items/${item_id}/diff`, { query });
      print(json, d, () =>
        [
          `v${d.from_version} -> v${d.to_version}: ${d.files.length ? `${d.files.length} file${d.files.length === 1 ? "" : "s"} changed` : "no changes"}`,
          ...d.files.map((f) => {
            const notes = [f.mode && MODE[f.mode], f.omitted && (OMITTED[f.omitted] ?? f.omitted)].filter(Boolean);
            return `\n${f.change} ${f.path}${notes.length ? ` (${notes.join("; ")})` : ""}${f.diff ? `\n${f.diff.trimEnd()}` : ""}`;
          }),
        ].join("\n"),
      );
    },
  }),
];
