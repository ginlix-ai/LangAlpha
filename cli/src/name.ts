import { basename } from "node:path";
import identity from "../sandbox/identity.json" with { type: "json" };

// Only the spelling of a hint depends on argv or the shim. Neither can
// select a different distribution, server default or credential store.
export const { command, aliases = [], displayName, namespace, defaultServer: sourceServer } = identity;
export const programs = [command, ...aliases];
// Keep the original variables for existing installations. A new namespace
// must never pick up another tool's generic NAME_TOKEN or NAME_URL.
const prefix = namespace === "langalpha" ? "LANGALPHA" : `${namespace.toUpperCase()}_CLI`;
export const ENV = {
  token: `${prefix}_TOKEN`,
  tokenFile: `${prefix}_TOKEN_FILE`,
  url: `${prefix}_URL`,
  allowHttp: `${prefix}_ALLOW_HTTP`,
};
const invoked = process.env[`${namespace.toUpperCase()}_CLI_NAME`] || basename(process.argv[1] ?? "");
export const invokedProgram = programs.find(name => name === invoked);
export const CLI_NAME = invokedProgram ?? command;
