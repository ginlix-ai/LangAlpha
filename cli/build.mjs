// One file, no runtime dependencies: the sandbox installs it by copying.
import { deepStrictEqual } from "node:assert";
import { build } from "esbuild";
import { readFileSync } from "node:fs";
import { binFor, buildServer, bundleHeader, identity } from "./scripts/identity.mjs";

const { version, bin, name } = JSON.parse(readFileSync(new URL("./package.json", import.meta.url)));
deepStrictEqual({ name, bin }, { name: identity.packageName, bin: binFor(identity) });
// Imports are hoisted above everything else in an ESM bundle, so the Node
// check is a banner: it runs before the CLI's own code on a Node too old for it.
const nodeGuard = readFileSync(new URL("./scripts/node-guard.js", import.meta.url), "utf8");

await build({
  entryPoints: ["src/main.ts"],
  outfile: "dist/la.mjs",
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node22",
  banner: { js: `${bundleHeader()}var laProgram = ${JSON.stringify(identity.command)};\n${nodeGuard}` },
  define: {
    __LA_VERSION__: JSON.stringify(version),
    // The server a bundle talks to when nothing names one. Left unset, a build
    // from source defaults to a local server; the npm release sets it.
    __LA_DEFAULT_SERVER__: JSON.stringify(buildServer()),
  },
  legalComments: "none",
});
