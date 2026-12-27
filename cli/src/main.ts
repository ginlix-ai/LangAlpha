import { bind, type Command, parseFor, select, synopsis } from "./commands/command.js";
import { COMMANDS } from "./commands/index.js";
import { resolveCredential } from "./credentials.js";
import { CliError, Exit } from "./errors.js";
import { commandHelp, unmatchedHelp } from "./help.js";
import { Api, VERSION } from "./http.js";
import { printable } from "./output.js";
import { CLI_NAME } from "./name.js";
import { preferPostQuantumTls } from "./tls.js";

/** No command matched: help when asked or when a group's commands are wanted. */
function unmatched(words: readonly string[], asked: boolean): number {
  const { stream, text, code } = unmatchedHelp(words, asked);
  process[stream].write(text);
  return code;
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
    if (process.env.LANGALPHA_SANDBOX_CLI && ["login", "logout", "connect"].includes(command.words[0]!)) {
      throw new CliError("Manage personal sign-ins and add computers outside the computer job.", Exit.auth);
    }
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
