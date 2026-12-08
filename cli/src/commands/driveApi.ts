// What every `la drive` command shares: the Drive's answers as types, the
// route prefix, the flags that name a space and a reason, and how a refusal is
// put in the CLI's words.
import type { Flag, Flags } from "../args.js";
import { CliError, Exit } from "../errors.js";
import { type Api, p } from "../http.js";
import { type Command, command, type Ctx } from "./command.js";
import { type Parsed, operandSpec } from "../grammar.js";

/** A person, or the agent (with its name and thread) that acted for one. */
export interface Who {
  kind: string;
  /** Whether the person (the one an agent acted for) is the caller. */
  yours?: boolean;
  /** That person's name, when the server has it. */
  user_name?: string | null;
  agent?: string | null;
  thread_id?: string | null;
}

export interface Memo {
  marked: boolean;
  status: "draft" | "final" | null;
  tickers: string[];
  final_seq: number | null;
}

export interface Entry {
  id: string;
  path: string;
  name: string;
  kind: "file" | "folder";
  size: number | null;
  sha256: string | null;
  is_text: boolean | null;
  version: number | null;
  modified_at: string;
  modified_by: Who | null;
  /** Null for a file that never was a memo; `marked: false` for one that was. */
  memo: Memo | null;
}

export interface Version {
  seq: number;
  size: number;
  created_at: string;
  actor: Who;
  note: string | null;
  restored_from: number | null;
  /** The check-out this version was made under; consecutive versions sharing one are a single change. */
  change_id?: string | null;
  /** When this old version goes; null for the current one and one kept without a limit. */
  expires_at?: string | null;
  /** Whether this version's bytes are text; absent from a server that does not say. */
  is_text?: boolean;
}

export const SPACE: Flag = { type: "string", value: "SPACE", help: "the Drive space: its folder name under .agents/drive/ or its id (default: personal); `la drive spaces` lists them" };
export const NOTE: Flag = {
  type: "string",
  value: "WHY",
  help: "why you made the change, in one line; kept with the version (a memo is changed after `la drive checkout`)",
};

export const base = (ctx: Pick<Ctx, "api" | "args">) => p`/api/v1/drive/${ctx.args.str("space") ?? "personal"}`;

/** The `--space` a command this one prints must carry to act in the same space: nothing for the personal one. */
export function spaceFlag(ctx: Pick<Ctx, "args">): string {
  const space = ctx.args.str("space");
  return space === undefined || space === "personal" ? "" : ` --space ${sh(space)}`;
}

export async function stat(ctx: Pick<Ctx, "api" | "args">, path: string): Promise<Entry> {
  return ctx.api.json<Entry>("GET", `${base(ctx)}/entry`, { query: { path } });
}

/** The longest note the server takes. */
const NOTE_MAX = 500;

/** A word as a shell reads it back whole, quoted only when it has to be: how a command these print names a path. */
export const sh = (word: string) => (/^[\w@%+=:,./-]+$/.test(word) ? word : `'${word.replace(/'/g, `'\\''`)}'`);

/** The note the caller gave (the `--note` flag, or `checkout` and `checkin`'s reason words), cut to the
 *  server's limit with a line on stderr when it was cut. */
export function noteOf(text: string | undefined): string | undefined {
  if (text === undefined) return undefined;
  const chars = [...text];
  if (chars.length <= NOTE_MAX) return text;
  process.stderr.write(`The note was longer than ${NOTE_MAX} characters; it was cut to fit.\n`);
  return chars.slice(0, NOTE_MAX).join("");
}

/** ``e`` with the sentence ``say`` gives for its refusal kind, keeping its exit code and facts; ``e`` itself when it gives none. */
export function reword(e: unknown, say: (reason: string) => string | undefined): unknown {
  if (!(e instanceof CliError) || !e.reason) return e;
  const message = say(e.reason);
  return message === undefined ? e : new CliError(message, e.code, { status: e.status, detail: e.detail, reason: e.reason });
}

/** A version's note, with where it was restored from. */
export const versionNote = (v: Pick<Version, "note" | "restored_from">) =>
  v.restored_from ? [`restored from v${v.restored_from}`, v.note].filter(Boolean).join(": ") : v.note;

export const when = (iso: string) => iso.slice(0, 16).replace("T", " ");

/**
 * Who made a change. The caller's own side reads `person` or `agent <name>`;
 * in a space other people share, a colleague reads by name and their agent as
 * `agent <name> of <colleague>`.
 */
export function by(who: Who | null | undefined): string {
  if (!who) return "-";
  const other = who.yours === false ? who.user_name || "a colleague" : null;
  if (who.kind !== "agent") return other ?? who.kind;
  const agent = who.agent ? `agent ${who.agent}` : "agent";
  return other ? `${agent} of ${other}` : agent;
}

/** A Drive file as the agent's computer shows it, in the file mount: `.agents/drive/<space>/<path>`,
 *  alone or after the folders of a path that starts as a filesystem one (`/`, `~/`, `./`, `../`).
 *  Any other path holding those folders is a Drive path that has them, so it stays as typed: a
 *  command must not act on another file than the one named. With nothing after the space's slash it
 *  is the space's root. */
const MOUNT_FORM = /^(?:(?:~|\.{0,2})\/(?:.*?\/)?)?\.agents\/drive\/([^/]+)\/(.*)$/;

/** The operands `la drive` commands name their Drive files by. */
const DRIVE_PATHS = ["path", "from", "to"];

/** The one value ``fromMount`` adds to the parsed values: the folder a mount path names, kept only when
 *  `--space` is an id, whose space can be compared with the folder's only through the spaces list (an
 *  async call, made in ``driveCommand``'s run). Its name holds a space, so no flag can be named it. */
const MOUNT_FOLDER = "mount folder";

/** A space's folder name under `.agents/drive/`, as against its id. */
const isFolderName = (s: string) => s === "personal" || s === "org" || s.startsWith("team-");

const twoSpaces = (a: string, b: string) =>
  new CliError(
    `This command names two Drive spaces, ${a} and ${b}, and acts in one. To move a file between spaces, use \`mv\` in Bash where it reaches the Drive, or \`la drive get\` the file, \`la drive put\` it with \`--space ${b}\`, then \`la drive rm\` it with \`--space ${a}\`.`,
    Exit.usage,
  );

/** ``parsed`` with each Drive path in the mount's form as the Drive path it stands for, and the space it
 *  names as `--space` when none was given. A command acts in one space, so paths that name two, or one
 *  that names another than `--space`, are refused here: left as typed, the server would take the second
 *  for a path inside the first space and move the file into folders of that name. Two different folder
 *  names are two spaces; a `--space` that is an id is compared with the folder in ``driveCommand``. */
export function fromMount(parsed: Parsed, operands: readonly string[]): Parsed {
  const words = [...parsed.operands];
  let space = parsed.values.get("space");
  let folder: string | undefined;
  let pending = false;
  operands.forEach((spec, i) => {
    const m = DRIVE_PATHS.includes(operandSpec(spec).name) && words[i] !== undefined ? MOUNT_FORM.exec(words[i]!) : null;
    if (!m) return;
    if (folder !== undefined && folder !== m[1]) throw twoSpaces(folder, m[1]!);
    if (typeof space === "string" && space !== m[1]) {
      if (isFolderName(space)) throw twoSpaces(space, m[1]!);
      pending = true;
    }
    folder = m[1];
    space ??= m[1];
    words[i] = m[2]!;
  });
  const values = space === undefined ? parsed.values : new Map(parsed.values).set("space", space);
  return { operands: words, values: pending && folder !== undefined ? new Map(values).set(MOUNT_FOLDER, folder) : values };
}

/** Refuses a command whose `--space` (an id) and mount path name different spaces; the same space by two names runs. */
async function sameSpace(ctx: Pick<Ctx, "api" | "args">): Promise<void> {
  const folder = ctx.args.str(MOUNT_FOLDER);
  const space = ctx.args.str("space");
  if (folder === undefined || space === undefined) return;
  // Both must name a space: the folder is already off the path, so one that names none (a team left or
  // renamed) would otherwise run the command on the same path in the other.
  const spaces = await spacesOf(ctx.api);
  if (spaceNamed(spaces, space).id !== spaceNamed(spaces, folder).id) throw twoSpaces(space, folder);
}

/** A list the server answers a page at a time, read on until ``limit`` items or its end: `items` and
 *  the cursor of what remains, null at the end. ``read`` asks for one page of at most ``size``. */
export async function paged<T>(
  limit: number,
  size: number,
  read: (limit: number, cursor?: string) => Promise<{ items: T[]; next?: string | null }>,
): Promise<{ items: T[]; next: string | null }> {
  const items: T[] = [];
  let next: string | null = null;
  do {
    const page = await read(Math.min(limit - items.length, size), next ?? undefined);
    items.push(...page.items);
    next = page.next ?? null;
  } while (next !== null && items.length < limit);
  return { items, next };
}

/** A `la drive` command: ``command``, taking its Drive paths in the mount's form too. */
export function driveCommand<const O extends readonly string[] = [], F extends Flags = {}>(c: Command<O, F>): Command<O, F> {
  return command({
    ...c,
    prepare: (parsed) => fromMount(parsed, c.operands ?? []),
    run: async (ctx) => {
      await sameSpace(ctx);
      return c.run(ctx);
    },
  });
}

export interface Space {
  id: string;
  kind: "personal" | "team" | "org";
  /** The team's or organization's name; null for a personal space. */
  name?: string | null;
  /** The one path segment under `.agents/drive/`, and what `--space` takes: `personal`, `org` or `team-<slug>`. */
  folder: string;
  usage: {
    bytes: number;
    /** Bytes only the trash holds; they do not count toward ``max_bytes``. */
    trash_bytes?: number;
    entries: number;
    /** A team or org space: the organization's whole allowance, shared by all its spaces. */
    max_bytes: number | null;
    /** What every space of the organization uses together; null for a personal space. */
    pool_bytes?: number | null;
    max_entries: number;
    max_upload_bytes?: number;
  };
  trash_days: number;
}

/** Bytes left of the allowance: the organization's pool for a team or org space, the space itself for a personal one; null without a limit. */
export function roomLeft(u: Space["usage"]): number | null {
  return u.max_bytes == null ? null : Math.max(0, u.max_bytes - (u.pool_bytes ?? u.bytes));
}

/** What the server sends for a space: an older one sends no folder. */
type SpaceRow = Omit<Space, "folder"> & { folder?: string };

/** The spaces the caller reaches. A server that sends no folder has one space of each kind, whose kind names it. */
export async function spacesOf(api: Api): Promise<Space[]> {
  const { spaces } = await api.json<{ spaces: SpaceRow[] }>("GET", "/api/v1/drive/spaces");
  return spaces.map((s) => ({ ...s, folder: s.folder ?? s.kind }));
}

/** The space ``want`` names, by id or folder; the person's own when it names none. A kind is not a name:
 *  several teams share one. */
export async function findSpace(api: Api, want: string | undefined): Promise<Space> {
  return spaceNamed(await spacesOf(api), want ?? "personal");
}

function spaceNamed(spaces: readonly Space[], name: string): Space {
  const space = spaces.find((s) => s.id === name || s.folder === name);
  if (!space) throw new CliError(`No Drive space ${name}`, Exit.notFound);
  return space;
}
