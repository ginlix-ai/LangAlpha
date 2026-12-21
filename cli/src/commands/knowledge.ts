// `la knowledge`: the organization's and teams' knowledge bases. They are read through Drive
// (`la drive ls --space kb-org`); what is here is how a file or a thread gets into one.
import { CLI_NAME } from "../name.js";
import { CliError, Exit } from "../errors.js";
import { type Api, p } from "../http.js";
import { print, table } from "../output.js";
import { command, type Command, type Ctx } from "./command.js";
import { driveCommand, isFolderName, noteOf, paged, reword, SPACE, spacesOf, when } from "./driveApi.js";
import { resolveThread } from "./threads.js";

interface KbEntry {
  root_entry_id: string;
  path: string;
  kind: "file" | "folder";
  title: string;
  summary: string | null;
  publisher_id: string;
  publisher_name: string | null;
  yours: boolean;
  may_change: boolean;
  seq: number;
  published_at: string;
  first_published_at: string;
  source_changed?: boolean | null;
}

interface Publication {
  publication_id: string;
  seq: number;
  title: string;
  summary: string | null;
  note: string | null;
  publisher_id: string;
  publisher_name: string | null;
  yours: boolean;
  published_at: string;
  files: { entry_id: string; path: string; seq: number; live: boolean }[];
}

const PAGE = 200;

const shown = (path: string, folder: string) => `.agents/drive/${folder}/${path}`;
const person = (name: string | null, yours: boolean) => (yours ? "you" : (name ?? "a colleague"));

/** An entry as typed, without a trailing `/` or the mount path of the knowledge base `kb` names (`.agents/drive/<folder>/`); the server takes the path or the id. `kb` may be its id, whose folder is read from the list of knowledge bases, and only when the path has a mount to strip. */
async function entryName(api: Api, typed: string, kb: string): Promise<string> {
  const folder = isFolderName(kb) || !typed.includes(".agents/drive/") ? kb : ((await spacesOf(api, "knowledge")).find((s) => s.id === kb)?.folder ?? kb);
  const mount = `.agents/drive/${folder}/`;
  let name = typed.replace(/^\/+/, "");
  const at = name.startsWith(mount) ? 0 : name.indexOf(`/${mount}`) + 1;
  if (at > 0 || name.startsWith(mount)) name = name.slice(at + mount.length);
  return name.replace(/\/+$/, "");
}

/** Every entry of a knowledge base, read a page at a time. */
async function entriesOf(ctx: Pick<Ctx, "api">, kb: string, limit = Infinity): Promise<KbEntry[]> {
  const { items } = await paged<KbEntry>(limit, PAGE, async (n, cursor) => {
    const page = await ctx.api.json<{ entries: KbEntry[]; next_cursor?: string | null }>("GET", p`/api/v1/knowledge/${kb}/entries`, {
      query: { limit: n, cursor },
    });
    return { items: page.entries, next: page.next_cursor };
  });
  return items;
}

const TO = { type: "string", value: "KB", required: true, help: `the knowledge base: its folder (kb-org, kb-team-<slug>) or id; \`${CLI_NAME} knowledge spaces\` lists them` } as const;

export const knowledge: Command[] = [
  command({
    words: ["knowledge", "spaces"],
    summary: "list the knowledge bases you reach and whether you can publish to each (they read as .agents/drive/<folder>/)",
    async run(ctx) {
      const list = await spacesOf(ctx.api, "knowledge");
      const rows = list.map((s) => ({ folder: s.folder, name: s.name, kind: s.kind, publish: s.can_publish ? "yes" : "no", manage: s.manager ? "yes" : "" }));
      print(ctx.json, list, () => table(rows, ["folder", "name", "kind", "publish", "manage"]));
    },
  }),
  command({
    words: ["knowledge", "ls"],
    summary: "list a knowledge base's entries; `source changed` marks one whose source you published from has changed since",
    operands: ["space"],
    async run(ctx) {
      const entries = await entriesOf(ctx, ctx.args.op("space"));
      const rows = entries.map((e) => ({
        path: e.kind === "folder" ? `${e.path}/` : e.path,
        title: e.title,
        by: person(e.publisher_name, e.yours),
        publishes: e.seq,
        updated: when(e.published_at),
        note: e.source_changed ? "source changed" : "",
      }));
      const columns = ["path", "title", "by", "publishes", "updated", ...(entries.some((e) => e.source_changed) ? ["note"] : [])];
      print(ctx.json, entries, () => table(rows, columns));
    },
  }),
  command({
    words: ["knowledge", "history"],
    summary: `list the publishes of one entry, newest first; <entry> is its path as \`${CLI_NAME} knowledge ls\` shows it, or its id`,
    operands: ["space", "entry"],
    async run(ctx) {
      const { publications } = await ctx.api.json<{ publications: Publication[] }>(
        "GET",
        p`/api/v1/knowledge/${ctx.args.op("space")}/entries/${await entryName(ctx.api, ctx.args.op("entry"), ctx.args.op("space"))}/history`,
      );
      const rows = publications.map((h) => ({
        seq: h.seq,
        published: when(h.published_at),
        by: person(h.publisher_name, h.yours),
        title: h.title,
        note: h.note,
        files: h.files.length,
      }));
      print(ctx.json, publications, () => table(rows, ["seq", "published", "by", "title", "note", "files"]));
    },
  }),
  driveCommand({
    words: ["knowledge", "publish"],
    summary:
      "publish a Drive file, folder or memo, or a thread (--thread), to a knowledge base as a copy; --update <entry> publishes a new version of an entry, from <path> or --thread when given, else from the source it was last published from. Run from a computer, it waits for the user's OK in the app",
    operands: ["path?"],
    flags: {
      to: TO,
      thread: { type: "string", value: "ID", help: "publish this thread instead of a Drive path" },
      update: { type: "string", value: "ENTRY", help: "an entry already in the knowledge base (its path or id): publish it again, from <path> or --thread if given, else from the source it was last published from" },
      path: { type: "string", value: "PATH", help: "the new entry's name at the top of the knowledge base, one segment with no `/` (default: the source's name); not with --update or --thread, whose page --title names" },
      title: { type: "string", value: "T", help: "the entry's title (default: the source's name, or the entry's last title)" },
      summary: { type: "string", value: "S", help: "one or two lines on what readers find in it" },
      note: { type: "string", value: "WHY", help: "what changed, for an update; kept in the entry's history" },
      space: { ...SPACE, help: "the Drive space of <path>, unless it is a .agents/drive/ path (default: personal)" },
    },
    async run(ctx) {
      const { args } = ctx;
      const path = args.opt("path");
      const thread = args.str("thread");
      const update = args.str("update");
      if (path !== undefined && thread !== undefined) {
        throw new CliError("Name what to publish: a Drive path, or --thread <id>, not both.", Exit.usage);
      }
      if (path === undefined && thread === undefined && update === undefined) {
        throw new CliError("Name what to publish: a Drive path, or --thread <id>; --update <entry> alone publishes the entry again from its last source.", Exit.usage);
      }
      if (thread !== undefined && args.str("path") !== undefined) {
        throw new CliError("A thread's page is named by its title; pass --title, not --path.", Exit.usage);
      }
      if (update !== undefined && args.str("path") !== undefined) {
        throw new CliError("--update keeps the entry where it is; leave out --path.", Exit.usage);
      }
      const to = args.str("to")!;
      const body = {
        source:
          thread !== undefined
            ? { kind: "thread", thread_id: await resolveThread(ctx.api, thread) }
            : path !== undefined
              ? { kind: "drive", space: args.str("space") ?? "personal", path }
              : undefined,
        path: args.str("path"),
        title: args.str("title"),
        summary: args.str("summary"),
        note: noteOf(args.str("note")),
        entry: update === undefined ? undefined : await entryName(ctx.api, update, to),
      };
      const out = await ctx.api.json<{ entry: KbEntry; created: boolean }>("POST", p`/api/v1/knowledge/${to}/publish`, { body }).catch((e) => {
        throw reword(e, (reason) => {
          if (reason !== "exists" || !(e instanceof CliError)) return undefined;
          const name = (e.detail as { detail?: { path?: unknown } } | undefined)?.detail?.path;
          const entry = typeof name === "string" ? name : "<entry>";
          // A thread's page is named by its title, so --path is not offered for it.
          const beside = thread !== undefined ? "--title <another name>" : "--path <another name>";
          return `${e.message} To publish a new version of it, add --update ${entry}; to publish beside it, pass ${beside}.`;
        });
      });
      const e = out.entry;
      const where = to.startsWith("kb-") ? shown(e.path, to) : `${e.path} in ${to}`;
      print(ctx.json, out, () => `${out.created ? "Published" : "Updated"} ${e.title} at ${where} (publish ${e.seq}).`);
    },
  }),
  command({
    words: ["knowledge", "unpublish"],
    summary:
      `take an entry out of a knowledge base (its history stays for a manager); <entry> is its path as \`${CLI_NAME} knowledge ls\` shows it, or its id. Run from a computer, it waits for the user's OK in the app`,
    operands: ["space", "entry"],
    async run(ctx) {
      const { trash_id } = await ctx.api.json<{ trash_id: string }>(
        "POST",
        p`/api/v1/knowledge/${ctx.args.op("space")}/entries/${await entryName(ctx.api, ctx.args.op("entry"), ctx.args.op("space"))}/unpublish`,
      );
      print(ctx.json, { trash_id }, () => `Unpublished ${ctx.args.op("entry")} from ${ctx.args.op("space")}.`);
    },
  }),
];
