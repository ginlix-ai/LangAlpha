import { type Command, flagList, GLOBAL, listed, synopsis } from "./commands/command.js";
import { COMMANDS } from "./commands/index.js";
import { VERSION } from "./http.js";
import { CLI_NAME } from "./name.js";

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
  return `langalpha ${VERSION}: LangAlpha from the command line

Usage: ${CLI_NAME} <command> [options]          ${CLI_NAME} <command> --help shows its options
       la is the short name, where your shell does not alias it to ls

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
