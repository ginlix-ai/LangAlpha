// Run once in a fresh source export, before any of its builds. A CLI-only
// export works too. Never rewrite an installed app or the source checkout.
import { existsSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { binFor, identity, validateIdentity } from "./identity.mjs";

const cli = fileURLToPath(new URL("..", import.meta.url));
const root = join(cli, "..");
const withAgent = process.argv[3] === "--with-agent";
if (process.argv.length !== (withAgent ? 4 : 3)) throw new Error("Usage: configure.mjs identity.json [--with-agent]");
const next = validateIdentity(JSON.parse(readFileSync(process.argv[2], "utf8")));
if (existsSync(join(root, ".git")) || existsSync(join(cli, ".git")) ||
    existsSync(join(cli, "dist")) || identity.command !== "langalpha" || next.command === identity.command) {
  throw new Error("Configure a separate distribution in a fresh git archive");
}

if (existsSync(join(root, "src/harness")) && !withAgent) {
  throw new Error("Use --with-agent in a full export to keep the agent's instructions in sync");
}

if (withAgent && !["src", "plugins", "web/src/pages/ChatAgent/utils"].every(path => existsSync(join(root, path)))) {
  throw new Error("--with-agent requires a full export with the backend, plugins and web app");
}
if (withAgent && !existsSync(join(cli, "node_modules/esbuild"))) {
  throw new Error("Run pnpm install --frozen-lockfile in the exported cli/ before configuring the app");
}

const pkg = JSON.parse(readFileSync(join(cli, "package.json"), "utf8"));
pkg.name = next.packageName;
pkg.description = `Command-line client for ${next.displayName}`;
pkg.bin = binFor(next);
writeFileSync(join(cli, "package.json"), JSON.stringify(pkg, null, 2) + "\n");
writeFileSync(join(cli, "sandbox/identity.json"), JSON.stringify(next, null, 2) + "\n");
const shim = join(cli, "sandbox/shim");
const prefix = next.namespace.toUpperCase();
writeFileSync(shim, readFileSync(shim, "utf8").replaceAll("LANGALPHA_CLI_NAME", `${prefix}_CLI_NAME`));
writeFileSync(join(cli, "README.md"), `# ${next.displayName} CLI

Install with \`npm install -g ${pkg.name}\`. Run \`${next.command} login\` to sign in
and \`${next.command} --help\` for commands. Pass \`--server URL\` or set
\`${prefix}_CLI_URL\` to choose a server. Sign-ins live in
\`$XDG_CONFIG_HOME/langalpha/cli/${next.namespace}/credentials.json\` (default \`~/.config/langalpha/cli/${next.namespace}/credentials.json\`).

Code running as your OS user can read your saved sign-ins. To keep them
private from agent jobs, use a separate OS account or a filesystem the
agent cannot access. In a computer job, pass \`--server\` with \`--token\`.
`);

// Built-in instructions include literal shell examples in tool descriptions,
// prompts and bundled skills. Render only command tokens in shipped sources,
// never model output, user content, filesystem paths or the web bridge's la.
function examples(dir) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      examples(path);
    } else if (entry.isFile() && /\.(?:py|md\.j2|md)$/.test(entry.name) && entry.name !== "AGENTS.md") {
      const original = readFileSync(path, "utf8");
      const inline = original.replace(/(?<=`)la(?=\s|`|:\s)/g, next.command);
      const rendered = entry.name.endsWith(".py") ? inline : inline.replace(/^([ \t]*(?:\$ )?)la(?=[ \t]|$)/gm, `$1${next.command}`);
      if (rendered !== original) writeFileSync(path, rendered);
    }
  }
}
if (withAgent) {
  examples(join(root, "src"));
  examples(join(root, "plugins"));
  await import("./gen-web-grammar.mjs");
}
