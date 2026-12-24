// What npm would ship, checked before it ships: only the bundle and the
// package's own docs, and a bundle that runs and reports this version.
// `npm pack` decides the list, so a new file in `files` or a missing build
// fails here rather than in someone's install.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { deepStrictEqual } from "node:assert";
import { binFor, bundleHeader, identity } from "./identity.mjs";

const SHIPS = ["LICENSE", "README.md", "dist/la.mjs", "package.json"];

const here = new URL("..", import.meta.url);
const { version, name, bin } = JSON.parse(readFileSync(new URL("package.json", here)));
deepStrictEqual({ name, bin }, { name: identity.packageName, bin: binFor(identity) });
const [packed] = JSON.parse(execFileSync("npm", ["pack", "--dry-run", "--json"], { cwd: here, encoding: "utf8" }));
const files = packed.files.map((f) => f.path).sort();

const problems = [];
if (JSON.stringify(files) !== JSON.stringify(SHIPS)) {
  problems.push(`ships ${files.join(", ")}; expected ${SHIPS.join(", ")}`);
}
const bundle = fileURLToPath(new URL("dist/la.mjs", here));
if (!readFileSync(bundle, "utf8").startsWith(bundleHeader())) {
  problems.push("the bundle was built for a different CLI identity or server");
} else {
  const reported = execFileSync(process.execPath, [bundle, "--version"], { encoding: "utf8" }).trim();
  if (reported !== version) problems.push(`the bundle reports "${reported}", not ${version}`);
}

if (problems.length) {
  console.error(`${name} package check failed:\n  ${problems.join("\n  ")}`);
  process.exit(1);
}
console.log(`${name} ${version}: ${files.join(", ")}`);
