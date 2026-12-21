// What every `la drive` command shares: the Drive's answers as types, the
// route prefix, the flags that name a space and a reason, and how a refusal is
// put in the CLI's words.
import { CLI_NAME } from "../name.js";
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
  /** The thread's handle, which `la threads` commands take for its id. */
  thread_handle?: string | null;
}

/** The thread ``who`` acted from, by its handle where it has one. */
export function threadOf(who: Who | null | undefined): string | null | undefined {
  return who?.thread_handle ?? who?.thread_id;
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

export const SPACE: Flag = { type: "string", value: "SPACE", help: `the Drive space: its folder name under .agents/drive/ or its id (default: personal); \`${CLI_NAME} drive spaces\` lists them` };
export const TO_SPACE: Flag = { type: "string", value: "SPACE", help: "the space <to> is in, where it is not the source's" };
export const NOTE: Flag = {
  type: "string",
  value: "WHY",
  help: `why you made the change, in one line; kept with the version (a memo is changed after \`${CLI_NAME} drive checkout\`)`,
};

export const base = (ctx: Pick<Ctx, "api" | "args">) => p`/api/v1/drive/${ctx.args.str("space") ?? "personal"}`;

/** The `--space` a command this one prints must carry to act in the same space: nothing for the personal one. */
export const spaceFlag = (ctx: Pick<Ctx, "args">) => spaceFlagFor(ctx.args.str("space"));

/** The `--space` a printed command carries to act in ``space``: nothing for the personal one. */
export const spaceFlagFor = (space?: string) => (space === undefined || space === "personal" ? "" : ` --space ${sh(space)}`);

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
export const isFolderName = (s: string) => s === "personal" || s === "org" || s.startsWith("team-") || s.startsWith("kb-");

/** What names the two sides of a refusal: a command that acts in one space points at the two that take two. */
const twoSpaces = (a: string, b: string, side?: "source" | "destination") =>
  new CliError(
    side === "source"
      ? `The source path is in ${b} but --space names ${a}. Name the source's space once; --to-space names where it goes.`
      : side === "destination"
        ? `The destination path is in ${b} but --to-space names ${a}. Name the destination's space once.`
        : `This command names two Drive spaces, ${a} and ${b}, and acts in one. To move or copy a file between spaces, use \`${CLI_NAME} drive mv\` or \`${CLI_NAME} drive cp\`.`,
    Exit.usage,
  );

/** Like ``MOUNT_FOLDER``, for the folder of a destination mount path beside a `--to-space` that is an id. */
const TO_MOUNT_FOLDER = "to mount folder";

/** The space flag a Drive path answers to, and where its mount folder is kept for ``sameSpace``. A
 *  one-space command has one side; `mv` and `cp` have two, `<from>`'s and `<to>`'s, which a refusal
 *  names by ``label``. */
interface Side {
  flag: "space" | "to-space";
  mount: string;
  label?: "source" | "destination";
}
const ONE: Side = { flag: "space", mount: MOUNT_FOLDER };
const SOURCE: Side = { ...ONE, label: "source" };
const DESTINATION: Side = { flag: "to-space", mount: TO_MOUNT_FOLDER, label: "destination" };

/** ``parsed`` with each Drive path in the mount's form as the Drive path it stands for, and the space it
 *  names as its side's flag when none was given. A side acts in one space, so paths that name two, or one
 *  that names another than its flag, are refused here: left as typed, the server would take the second
 *  for a path inside the first space and move the file into folders of that name. Two different folder
 *  names are two spaces; a flag that is an id is compared with the folder in ``sameSpace``. */
export function fromMount(parsed: Parsed, operands: readonly string[], sideOf: (operand: string) => Side = () => ONE): Parsed {
  const words = [...parsed.operands];
  const sides = new Map<Side, { space?: string; folder?: string; pending: boolean }>();
  operands.forEach((spec, i) => {
    const name = operandSpec(spec).name;
    const m = DRIVE_PATHS.includes(name) && words[i] !== undefined ? MOUNT_FORM.exec(words[i]!) : null;
    if (!m) return;
    const side = sideOf(name);
    const given = parsed.values.get(side.flag);
    const at = sides.get(side) ?? { space: typeof given === "string" ? given : undefined, pending: false };
    sides.set(side, at);
    if (at.folder !== undefined && at.folder !== m[1]) throw twoSpaces(at.folder, m[1]!, side.label);
    if (at.space !== undefined && at.space !== m[1]) {
      if (isFolderName(at.space)) throw twoSpaces(at.space, m[1]!, side.label);
      at.pending = true;
    }
    at.folder = m[1];
    at.space ??= m[1];
    words[i] = m[2]!;
  });
  const values = new Map(parsed.values);
  for (const [side, at] of sides) {
    if (at.space !== undefined) values.set(side.flag, at.space);
    if (at.pending) values.set(side.mount, at.folder!);
  }
  return { operands: words, values };
}

/** Refuses a side whose flag (an id) and mount path name different spaces; the same space by two names
 *  runs. ``spaces`` is the list when the caller has it already. */
async function sameSpace(ctx: Pick<Ctx, "api" | "args">, side: Side, spaces?: readonly Space[]): Promise<void> {
  const folder = ctx.args.str(side.mount);
  const space = ctx.args.str(side.flag);
  if (folder === undefined || space === undefined) return;
  // Both must name a space: the folder is already off the path, so one that names none (a team left or
  // renamed) would otherwise run the command on the same path in the other.
  spaces ??= await spacesOf(ctx.api);
  if (spaceNamed(spaces, space).id !== spaceNamed(spaces, folder).id) throw twoSpaces(space, folder, side.label);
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

/** A `la drive` command: ``command``, taking its Drive paths in the mount's form too. One that declares
 *  `--to-space` (`mv`, `cp`) has two sides; its own ``prepare`` reads the operands after the mount's. */
export function driveCommand<const O extends readonly string[] = [], F extends Flags = {}>(c: Command<O, F>): Command<O, F> {
  const between = c.flags !== undefined && "to-space" in c.flags;
  const sideOf = (operand: string) => (!between ? ONE : operand === "to" ? DESTINATION : SOURCE);
  return command({
    ...c,
    prepare: (parsed) => {
      const read = fromMount(parsed, c.operands ?? [], sideOf);
      return c.prepare?.(read) ?? read;
    },
    run: async (ctx) => {
      await sameSpace(ctx, sideOf("from"));
      return c.run(ctx);
    },
  });
}

/** Where `mv` or `cp` puts its file: undefined when that is the source's own space, else the destination
 *  to send as `to_space` and both spaces' folders, for the lines that say where things are. A folder name
 *  and an id of one space are one space, which only the spaces list can tell, so it is asked only when the
 *  two names differ and one is an id. Its destination side is checked here, not in ``driveCommand``, so
 *  the list is asked for once. */
export async function destination(ctx: Pick<Ctx, "api" | "args">): Promise<{ to: string; toFolder: string; fromFolder: string } | undefined> {
  const from = ctx.args.str("space") ?? "personal";
  const to = ctx.args.str("to-space");
  // A mount folder is kept only beside a `--to-space` that is an id, which ``sameSpace`` has to compare.
  if (to === undefined || (to === from && ctx.args.str(DESTINATION.mount) === undefined)) return undefined;
  if (isFolderName(from) && isFolderName(to)) return { to, toFolder: to, fromFolder: from };
  const spaces = await spacesOf(ctx.api);
  await sameSpace(ctx, DESTINATION, spaces);
  const dest = spaceNamed(spaces, to);
  const source = spaceNamed(spaces, from);
  return source.id === dest.id ? undefined : { to, toFolder: dest.folder, fromFolder: source.folder };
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
  /** `files`, or `knowledge` for a knowledge base; absent from a server that has none. */
  purpose?: "files" | "knowledge";
  /** A knowledge base: it changes only by publishing to it. */
  read_only?: boolean;
  /** A knowledge base: whether the caller may publish to it, and whether they manage it. */
  can_publish?: boolean;
  manager?: boolean;
  team_id?: string | null;
}

/** Bytes left of the allowance: the organization's pool for a team or org space, the space itself for a personal one; null without a limit. */
export function roomLeft(u: Space["usage"]): number | null {
  return u.max_bytes == null ? null : Math.max(0, u.max_bytes - (u.pool_bytes ?? u.bytes));
}

/** What the server sends for a space: an older one sends no folder. */
type SpaceRow = Omit<Space, "folder"> & { folder?: string };

/** The spaces the caller reaches, knowledge bases included. A server that sends no folder has one space of each kind, whose kind names it. */
export async function spacesOf(api: Api, purpose: "all" | "knowledge" = "all"): Promise<Space[]> {
  const { spaces } = await api.json<{ spaces: SpaceRow[] }>("GET", "/api/v1/drive/spaces", { query: { purpose } });
  // A server from before knowledge bases ignores `purpose` and sends only Drive spaces.
  return spaces.filter((s) => purpose !== "knowledge" || s.purpose === "knowledge").map((s) => ({ ...s, folder: s.folder ?? s.kind }));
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
