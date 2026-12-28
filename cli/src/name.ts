import { basename } from "node:path";
import identity from "../sandbox/identity.json" with { type: "json" };

// Only shown words depend on argv, the shim or a job's product name. None can
// select a different distribution, server default or credential store.
export const { command, aliases = [], namespace, defaultServer: sourceServer } = identity;
// The deployment that runs a job names its product, whichever build of the CLI
// is on the computer.
const product = process.env.LANGALPHA_PRODUCT_NAME?.trim();
export const displayName = product && !/[\p{Cc}\p{Zl}\p{Zp}]/u.test(product) ? product : identity.displayName;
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
const shim = process.env[`${namespace.toUpperCase()}_CLI_NAME`];
const invoked = shim || basename(process.argv[1] ?? "");
export const invokedProgram = programs.find(name => name === invoked);
// npx installs neither name, and runs whichever of the two it finds first.
export const CLI_NAME = !shim && process.env.npm_command === "exec" ? `npx ${identity.packageName}` : (invokedProgram ?? command);
