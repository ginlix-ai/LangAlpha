import { bind, type Command, listed, parseFor, select, synopsis } from "./commands/command.js";
import { COMMANDS } from "./commands/index.js";
import { resolveCredential } from "./credentials.js";
import { CliError, Exit } from "./errors.js";
import { commandHelp, commandLines, help } from "./help.js";
import { Api, VERSION } from "./http.js";
import { printable } from "./output.js";
import { CLI_NAME } from "./name.js";
import { preferPostQuantumTls } from "./tls.js";

/** No command matched: help when asked or when a group's commands are wanted. */
function unmatched(words: readonly string[], asked: boolean): number {
  if (words.length === 0 || words[0] === "help") {
    process.stdout.write(help());
    return words.length || asked ? Exit.ok : Exit.usage;
  }
  const group = listed(COMMANDS).filter((c) => c.words[0] === words[0]);
  asked ||= words.includes("--help") || words.includes("-h");
  if (group.length && (words.length === 1 || words[1]!.startsWith("-"))) {
    (asked ? process.stdout : process.stderr).write(`${commandLines(group)}\n`);
    return asked ? Exit.ok : Exit.usage;
  }
  const named = words.slice(0, group.length ? 2 : 1).join(" ");
  process.stderr.write(`Unknown command: ${printable(named)}\n\n${group.length ? `${commandLines(group)}\n` : help()}`);
  return Exit.usage;
}

export async function main(argv: string[]): Promise<number> {
  preferPostQuantumTls();
  let json = argv.includes("--json");
  let command: Command | undefined;
  try {
    const selection = select(COMMANDS, argv);
    command = selection.command;
    const parsed = parseFor(command, selection.rest);
    const { values } = parsed;
    json = values.has("json");
    if (values.has("version")) {
      process.stdout.write(`${VERSION}\n`);
      return Exit.ok;
    }
    if (!command) return unmatched(selection.words, values.has("help"));
    if (values.has("help")) {
      process.stdout.write(commandHelp(command));
      return Exit.ok;
    }
    const args = bind(command, parsed);
    const api = new Api(resolveCredential({ server: args.str("server"), token: args.str("token") }));
    return (await command.run({ api, args, json, argv: selection.passed })) ?? Exit.ok;
  } catch (e) {
    const err = e instanceof CliError ? e : new CliError(e instanceof Error ? e.message : String(e));
    if (json) {
      process.stderr.write(`${JSON.stringify({ error: err.message, status: err.status, detail: err.detail })}\n`);
    } else {
      // A usage error of our own, not a server's 400 or 422, shows how the command goes.
      const how = command && err.code === Exit.usage && err.status === undefined ? `\nUsage: ${CLI_NAME} ${synopsis(command)}` : "";
      process.stderr.write(`${CLI_NAME}: ${printable(err.message)}${how}\n`);
    }
    return err.code;
  }
}

main(process.argv.slice(2)).then(
  (code) => {
    process.exitCode = code;
  },
  (e) => {
    process.stderr.write(`${CLI_NAME}: ${printable(e instanceof Error ? e.message : String(e))}\n`);
    process.exitCode = Exit.error;
  },
);
