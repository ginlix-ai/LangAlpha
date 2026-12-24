// Bundle the TypeScript generator with the identity currently in the export.
// Run it from cli/ even when configure was called from another directory.
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const cwd = fileURLToPath(new URL("..", import.meta.url));
const { outputFiles } = await build({
  absWorkingDir: cwd,
  entryPoints: ["scripts/gen-web-grammar.ts"],
  bundle: true,
  platform: "node",
  format: "esm",
  write: false,
});
execFileSync(process.execPath, ["--input-type=module"], { cwd, input: outputFiles[0].contents });
