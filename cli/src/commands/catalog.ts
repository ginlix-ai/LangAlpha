// `la catalog`: the organization's skill catalog, read-only. A computer's token cannot change
// the catalog, since any code on the computer holds it: publishing, rollback and deploys are the
// app's, or the agent's catalog tools, which the server runs for the user.
import { mkdirSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { dirname, resolve, sep } from "node:path";
import { CliError, Exit } from "../errors.js";
import { type Api, p } from "../http.js";
import { print, table } from "../output.js";
import { command, type Command } from "./command.js";
import { when } from "./driveApi.js";

interface Audience {
  org: boolean;
  teams: { id: string; name: string }[];
}

interface Item {
  item_id: string;
  kind: "skill";
  name: string;
  description: string;
  live_version: number | null;
  draft_version: number | null;
  last_version: number;
  audience: Audience;
  reaches_me: boolean;
  maintainer: boolean;
  waiting: boolean;
  shadows_own: boolean;
  live_note: string | null;
  live_published_at: string | null;
  updated_at: string;
}

interface Version {
  version: number;
  note: string | null;
  publisher_name: string | null;
  published_at: string;
  content_hash: string;
  file_count: number;
  archive_bytes: number;
  live: boolean;
  draft: boolean;
}

interface Detail extends Item {
  versions: Version[];
  maintainers: { user_id: string; name: string | null; email: string | null }[];
}

const audienceOf = (a: Audience) => {
  const names = [...(a.org ? ["organization"] : []), ...a.teams.map((t) => t.name)];
  return names.length ? names.join(", ") : "no audience yet";
};

/** The item `name` names: the catalog is listed and its names matched exactly. */
async function itemNamed(api: Api, name: string): Promise<Item> {
  const { items } = await api.json<{ items: Item[] }>("GET", "/api/v1/org-catalog/items");
  const found = items.find((i) => i.name === name);
  if (!found) throw new CliError(`No skill named "${name}" in the catalog; \`la catalog list\` shows what is there`, Exit.notFound);
  return found;
}

function versionOf(raw: string): number {
  const version = Number(raw.replace(/^v/, ""));
  if (!Number.isInteger(version) || version < 1) throw new CliError(`"${raw}" is not a version number`, Exit.usage);
  return version;
}

export const catalog: Command[] = [
  command({
    words: ["catalog", "list"],
    summary: "list the skills in the organization's catalog you can see: live version, audience, whether you maintain it and whether it reaches you",
    async run({ api, json }) {
      const out = await api.json<{ items: Item[] }>("GET", "/api/v1/org-catalog/items");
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
      const d = await api.json<Detail>("GET", p`/api/v1/org-catalog/items/${item_id}`);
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
    },
    async run({ api, args, json }) {
      const item = await itemNamed(api, args.op("name"));
      const version = args.opt("version") === undefined ? (item.live_version ?? item.last_version) : versionOf(args.opt("version")!);
      const dir = resolve(args.str("to") ?? item.name);
      if (statSync(dir, { throwIfNoEntry: false }) && readdirSync(dir).length > 0)
        throw new CliError(`${dir} is not empty; name a new folder with --to`, Exit.usage);
      const { files } = await api.json<{ files: { path: string; content: string }[] }>(
        "GET",
        p`/api/v1/org-catalog/items/${item.item_id}/versions/${String(version)}/files`,
      );
      // Every path is checked before anything is written, so a bad one leaves no half-written folder.
      const writes = files.map((f) => {
        const path = resolve(dir, f.path);
        if (!path.startsWith(dir + sep)) throw new CliError(`The server names a path outside the folder: ${f.path}`, Exit.error);
        return { path, bytes: Buffer.from(f.content, "base64") };
      });
      for (const { path, bytes } of writes) {
        mkdirSync(dirname(path), { recursive: true });
        writeFileSync(path, bytes);
      }
      const out = { name: item.name, version, folder: dir, files: files.map((f) => f.path) };
      print(json, out, () => `Wrote ${item.name} v${version} (${files.length} file${files.length === 1 ? "" : "s"}) to ${dir}`);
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
        files: { path: string; change: string; diff: string | null; binary: boolean }[];
      }>("GET", p`/api/v1/org-catalog/items/${item_id}/diff`, { query });
      print(json, d, () =>
        [
          `v${d.from_version} -> v${d.to_version}: ${d.files.length ? `${d.files.length} file${d.files.length === 1 ? "" : "s"} changed` : "no changes"}`,
          ...d.files.map((f) => `\n${f.change} ${f.path}${f.binary ? " (binary)" : ""}${f.diff ? `\n${f.diff.trimEnd()}` : ""}`),
          ...(d.truncated ? ["\n(later files are listed without their text: the diff passed its size limit)"] : []),
        ].join("\n"),
      );
    },
  }),
];
