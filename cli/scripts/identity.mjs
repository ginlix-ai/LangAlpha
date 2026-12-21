import { readFileSync } from "node:fs";

function validateServer(value) {
  const url = new URL(value);
  if (typeof value !== "string" || !/^https?:\/\/[^/?#\s]+(?:\/[^?#\s]*)?$/.test(value) || value.includes("\\") || url.username || url.password) {
    throw new Error("Expected an http(s) server URL without credentials, query or fragment");
  }
  return value;
}

export function validateIdentity({ packageName, command, aliases = [], displayName, namespace, defaultServer }) {
  if (!Array.isArray(aliases)) throw new Error("Expected a list of aliases");
  const names = [command, ...aliases];
  if (new Set(names).size !== names.length ||
      names.some(name => typeof name !== "string" || !/^[a-z][a-z0-9-]*$/.test(name) ||
        ["agent-browser", "node", "sh", "bash", "env", "dirname"].includes(name))) {
    throw new Error("Expected distinct, shell-safe CLI names");
  }
  if (typeof namespace !== "string" || !/^[a-z][a-z0-9]*$/.test(namespace) ||
      typeof displayName !== "string" || !displayName.trim() || /[\p{Cc}\p{Zl}\p{Zp}]/u.test(displayName) ||
      typeof packageName !== "string" || !/^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*$/.test(packageName)) {
    throw new Error("Invalid CLI namespace, display name or package name");
  }
  const upstream = command === "langalpha";
  if (upstream !== (namespace === "langalpha") || upstream !== (packageName === "langalpha") ||
      (!upstream && names.some(name => name === "la" || name === "langalpha"))) {
    throw new Error("Choose a separate package, command names and credential namespace");
  }
  return { packageName, command, aliases, displayName, namespace, defaultServer: validateServer(defaultServer) };
}

export const identity = validateIdentity(JSON.parse(readFileSync(new URL("../sandbox/identity.json", import.meta.url))));
export function buildServer() {
  return validateServer(process.env[`${identity.namespace.toUpperCase()}_CLI_DEFAULT_SERVER`] || identity.defaultServer);
}

// Read by check-package and the sandbox installer before running the bundle.
// Keep this on the second line so the backend needs neither Node nor the npm package.
export function bundleHeader() {
  return `#!/usr/bin/env node\n// cli-identity ${JSON.stringify({ ...identity, defaultServer: buildServer() })}\n`;
}

export function binFor({ command, aliases }) {
  return Object.fromEntries([command, ...aliases].map(name => [name, "dist/la.mjs"]));
}
