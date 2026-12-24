import { linkSync, mkdtempSync, readFileSync, renameSync, rmSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { CLI_NAME } from "../name.js";
import { usage } from "../errors.js";
import { p } from "../http.js";
import { print, table } from "../output.js";
import { type Command, command, type Row } from "./command.js";

interface Listing {
  secrets: { name: string; description: string | null; created_at: string; updated_at: string }[];
  remaining_slots: number;
}

/** The most .env text the server takes, in characters. */
const MAX_IMPORT_CHARS = 256 * 1024;

interface Imported {
  created: string[];
  /** Each with a reason code such as `no_value`; a line that is not a valid
   *  `NAME=` is named by its number, never its text. */
  skipped: { name: string; reason: string }[];
}

/** What --remove did: the file is deleted only when every variable in it was
 *  saved and it still holds exactly what was sent. */
type Removal =
  | { kind: "deleted" | "kept_skipped" | "kept_changed" | "not_asked" }
  | { kind: "kept_aside"; at: string };

function importReport(file: string, res: Imported, removal: Removal): string {
  const lines = [`Imported ${res.created.length} from ${file}: ${res.created.join(", ")}.`];
  if (res.skipped.length) {
    lines.push(`Skipped: ${res.skipped.map((s) => `${s.name} (${s.reason.replaceAll("_", " ")})`).join(", ")}.`);
  }
  if (res.skipped.some((s) => s.reason === "already_saved")) {
    lines.push(`An import never replaces a saved secret; to change one, ${CLI_NAME} vault request NAME, so the user types it.`);
  }
  lines.push(`Read them in code with vault.get("NAME"), or vault.load_env() for all of them.`);
  lines.push(
    removal.kind === "kept_aside"
      ? `Kept ${file} as ${removal.at}: it changed while the import waited, and it could not be put back without replacing what is at ${file} now.`
      : {
          deleted: `Deleted ${file}.`,
          kept_skipped: `Kept ${file}: it holds variables that were not imported.`,
          kept_changed: `Kept ${file}: it changed while the import waited.`,
          not_asked: `${file} still holds the values; delete it once nothing reads it.`,
        }[removal.kind],
  );
  return lines.join("\n");
}

function removeIfUnchanged(file: string, sent: string, res: Imported): Removal {
  if (res.skipped.length) return { kind: "kept_skipped" };
  // Moved aside before the compare, so what is deleted is what was compared:
  // a write landing after the move makes a new file under the name. Into a
  // folder of this run's own beside it: the same filesystem, and no earlier
  // run's kept file to replace.
  const dir = mkdtempSync(join(dirname(file), ".la-import-"));
  const aside = join(dir, basename(file));
  try {
    renameSync(file, aside);
  } catch {
    rmSync(dir, { recursive: true });
    return { kind: "kept_changed" }; // gone already: nothing to delete
  }
  let now: string | undefined;
  try {
    now = readFileSync(aside, "utf8");
  } catch {
    // Unreadable now: put back below.
  }
  if (now === sent) {
    rmSync(dir, { recursive: true });
    return { kind: "deleted" };
  }
  if (!putBack(aside, file)) return { kind: "kept_aside", at: aside };
  rmSync(dir, { recursive: true });
  return { kind: "kept_changed" };
}

/** Back under its name by hard link, which never replaces a file that took
 *  the name meanwhile. Where that fails (the name taken, or a filesystem
 *  without hard links), it stays at `aside`. */
function putBack(aside: string, file: string): boolean {
  try {
    linkSync(aside, file);
  } catch {
    return false;
  }
  return true;
}

export const vault: Command[] = [
  command({
    words: ["vault", "list"],
    summary: "list the names and descriptions of the secrets in the user's vault, never their values",
    async run({ api, json }) {
      const res = await api.json<Listing>("GET", "/api/v1/cli/vault/secrets");
      print(json, res, () => table(res.secrets as Row[], ["name", "description", "updated_at"]));
    },
  }),
  command({
    words: ["vault", "request"],
    summary: "ask the user to type a secret in the app and wait for them; the value goes straight to their vault, never through you",
    operands: ["name"],
    flags: {
      description: { type: "string", value: "D", help: "what the secret is, shown to the user and kept with it" },
      reason: { type: "string", value: "R", help: "why you need it now, shown to the user" },
    },
    async run({ api, args, json }) {
      const name = args.op("name");
      const body = { description: args.str("description") ?? "", reason: args.str("reason") ?? "" };
      const res = await api.json<{ name: string }>("POST", p`/api/v1/cli/vault/secrets/${name}/request`, { body });
      print(
        json,
        res,
        () => `Saved ${name}. Read it in code with vault.get("${name}"), or use \${vault:${name}} in an MCP server's config.`,
      );
    },
  }),
  command({
    words: ["vault", "import"],
    summary:
      `save a .env file's new variables to the user's vault, after the user approves their names in the app; ${CLI_NAME} reads the file, so its values never pass through you`,
    operands: ["file"],
    flags: {
      only: { type: "string", value: "A,B", help: "import only these variables" },
      skip: { type: "string", value: "A,B", help: "leave these variables out" },
      reason: { type: "string", value: "R", help: "why, shown to the user" },
      remove: { type: "bool", help: "delete the file once every variable in it is saved, unless it changed meanwhile" },
    },
    async run({ api, args, json }) {
      const file = args.op("file");
      const only = args.list("only");
      const skip = args.list("skip") ?? [];
      const remove = args.has("remove");
      if (remove && (only || skip.length)) throw usage("--remove deletes the whole file, so it can't take --only or --skip");
      let content: string;
      try {
        content = readFileSync(file, "utf8");
      } catch (e) {
        throw usage(`Can't read ${file}: ${(e as NodeJS.ErrnoException).code ?? String(e)}`);
      }
      // Checked here too: a refusal past the limit must not echo the file.
      if (content.length > MAX_IMPORT_CHARS) throw usage(`${file} is over ${MAX_IMPORT_CHARS} characters`);
      const body = { content, only, skip, source: resolve(file), reason: args.str("reason") ?? "" };
      const res = await api.json<Imported>("POST", "/api/v1/cli/vault/import", { body });
      const removal: Removal = remove ? removeIfUnchanged(file, content, res) : { kind: "not_asked" };
      const keptAs = removal.kind === "kept_aside" ? { kept_as: removal.at } : {};
      print(json, { ...res, removed: removal.kind === "deleted", ...keptAs }, () => importReport(file, res, removal));
    },
  }),
  command({
    words: ["vault", "delete"],
    summary: "delete a secret from the user's vault, after the user approves it in the app",
    operands: ["name"],
    async run({ api, args, json }) {
      const name = args.op("name");
      await api.call("DELETE", p`/api/v1/cli/vault/secrets/${name}`);
      print(json, { name, deleted: true }, () => `Deleted ${name}`);
    },
  }),
];
