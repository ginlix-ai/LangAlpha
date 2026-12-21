import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const src = readFileSync(new URL("../scripts/node-guard.js", import.meta.url), "utf8");
const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));

/** Run the guard as the bundle does, against a fake `process`. */
function run(version: string, tty = false) {
  const out: string[] = [];
  const exits: number[] = [];
  const fake = {
    versions: { node: version },
    stderr: { isTTY: tty, write: (s: string) => out.push(s) },
    exit: (c: number) => exits.push(c),
  };
  new Function("process", "laProgram", src)(fake, "langalpha");
  return { out: out.join(""), exits };
}

describe("node guard", () => {
  it.each(["18.19.0", "16.20.2", "19.9.0"])("refuses %s", (v) => {
    const { out, exits } = run(v, true);
    expect(exits).toEqual([1]);
    expect(out).toBe(`langalpha needs Node.js 20 or newer (this is v${v}). Install a current Node.js LTS: https://nodejs.org\n`);
  });

  it.each(["20.19.0", "21.0.0", "22.19.9", "23.11.0", "24.4.1"])("runs %s and says so on a terminal", (v) => {
    const { out, exits } = run(v, true);
    expect(exits).toEqual([]);
    expect(out).toBe(
      `Node.js ${v} lacks post-quantum TLS key exchange. 22.20 or newer in the 22 line, or 24.5 or newer, adds it.\n`,
    );
  });

  it("says nothing on an older Node when stderr is not a terminal", () => {
    expect(run("22.19.9", false)).toEqual({ out: "", exits: [] });
  });

  it.each(["22.20.0", "22.23.4", "24.5.0", "24.22.1", "25.0.0", "26.1.0"])("accepts %s quietly", (v) => {
    expect(run(v, true)).toEqual({ out: "", exits: [] });
  });

  it("is ES5: nothing newer than the oldest Node that might run it could choke on", () => {
    expect(src.replace(/^\/\/.*$/gm, "")).not.toMatch(/=>|\b(let|const|class|async|await|import|export)\b|`/);
  });

  it("refuses exactly what the engines range excludes", () => {
    expect(pkg.engines.node).toBe(">=20");
    expect(run("19.9.0").exits).toEqual([1]);
    expect(run("20.0.0").exits).toEqual([]);
  });
});
