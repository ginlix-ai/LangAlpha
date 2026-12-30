import { type Command, flagList, GLOBAL, listed, synopsis } from "./commands/command.js";
import { COMMANDS } from "./commands/index.js";
import { Exit } from "./errors.js";
import { VERSION } from "./http.js";
import { aliases, CLI_NAME, displayName } from "./name.js";
import { printable } from "./output.js";

// A synopsis this long or shorter keeps its summary on the same line.
const COLUMN = 44;

export function commandLines(commands: readonly Command[]): string {
  return commands
    .map((c) => {
      const s = synopsis(c);
      return s.length <= COLUMN ? `  ${s.padEnd(COLUMN)}  ${c.summary}` : `  ${s}\n  ${" ".repeat(COLUMN)}  ${c.summary}`;
    })
    .join("\n");
}

export function help(): string {
  // One-word commands (login, logout, whoami) stand together.
  const group = (c: Command) => (c.words.length > 1 ? c.words[0] : "");
  const shown = listed(COMMANDS);
  const groups = [...new Set(shown.map(group))].map((g) => commandLines(shown.filter((c) => group(c) === g)));
  const laOnly = aliases.length === 1 && aliases[0] === "la";
  const note = aliases.length === 0 || (laOnly && CLI_NAME === "la") ? "" : laOnly
    ? "\n       la is the short name, where your shell does not alias it to ls"
    : `\n       Aliases: ${aliases.join(", ")}`;
  return `${CLI_NAME} ${VERSION}: ${displayName} from the command line

Usage: ${CLI_NAME} <command> [options]          ${CLI_NAME} <command> --help shows its options${note}

${groups.join("\n\n")}

  WS is a workspace id, its exact name, or "home". A thread's id may be its handle.

Options:
${flagList(GLOBAL)}

Exit codes: 0 ok, 1 error, 2 usage, 3 not signed in, not allowed, or declined in the app,
            4 not found, 5 conflict, 6 the turn is waiting for approval,
            7 the turn failed or was cancelled.
`;
}

export function commandHelp(c: Command): string {
  const options = c.flags && Object.keys(c.flags).length ? `\nOptions:\n${flagList(c.flags)}\n` : "";
  return `Usage: ${CLI_NAME} ${synopsis(c)}\n\n${c.summary}\n${options}\nGlobal options:\n${flagList(GLOBAL)}\n`;
}

/** What to print when no command matched ``words``: help when asked or when a
 *  group's commands are wanted. A group is the longest run of leading words
 *  that begins longer commands (``drive``, ``drive memo``, ``admin catalog``);
 *  one whose every command is hidden is listed whole, since the caller named it. */
export function unmatchedHelp(
  words: readonly string[],
  asked: boolean,
  commands: readonly Command[] = COMMANDS,
): { stream: "stdout" | "stderr"; text: string; code: number } {
  if (words.length === 0 || words[0] === "help") return { stream: "stdout", text: help(), code: words.length || asked ? Exit.ok : Exit.usage };
  asked ||= words.includes("--help") || words.includes("-h");
  const flag = words.findIndex((w) => w.startsWith("-"));
  const bare = flag === -1 ? words : words.slice(0, flag);
  let depth = bare.length;
  let members: Command[] = [];
  for (; depth > 0; depth--) {
    members = commands.filter((c) => c.words.length > depth && bare.slice(0, depth).every((w, i) => c.words[i] === w));
    if (members.length) break;
  }
  const shown = listed(members);
  const group = shown.length ? shown : members;
  if (group.length && depth === bare.length) {
    return { stream: asked ? "stdout" : "stderr", text: `${commandLines(group)}\n`, code: asked ? Exit.ok : Exit.usage };
  }
  const named = words.slice(0, depth + 1).join(" ");
  return { stream: "stderr", text: `Unknown command: ${printable(named)}\n\n${group.length ? `${commandLines(group)}\n` : help()}`, code: Exit.usage };
}
