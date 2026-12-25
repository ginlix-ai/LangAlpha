import { execFile, execFileSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, expect, it } from "vitest";

const fixture = { command: "quillbox", packageName: "quillbox-cli", displayName: "Quill Box", namespace: "quillbox" };
const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function home() {
  const root = mkdtempSync(join(tmpdir(), "cli-pair-"));
  roots.push(root);
  return root;
}

// Use the real build and npm bin layout, without writing the checkout's dist/.
function build(root: string, server: string, alternate?: { aliases?: string[] }) {
  const cwd = join(root, alternate ? "other" : "upstream", "cli");
  mkdirSync(cwd, { recursive: true });
  for (const part of ["package.json", "build.mjs", "sandbox", "src", "scripts", "LICENSE"]) cpSync(part, join(cwd, part), { recursive: true });
  symlinkSync(resolve("node_modules"), join(cwd, "node_modules"), "junction");
  const env = { PATH: process.env.PATH, HOME: root, LANGALPHA_CLI_DEFAULT_SERVER: alternate ? "https://wrong.invalid" : server };
  if (alternate) {
    for (const dir of ["src", "plugins"]) mkdirSync(join(cwd, "..", dir));
    const utils = join(cwd, "../web/src/pages/ChatAgent/utils");
    mkdirSync(utils, { recursive: true });
    const example = join(cwd, "../plugins/SKILL.md");
    const skill = "Run `CLI threads list`. Keep `la.source`, `la-grid` and `langalpha-helper`.\nCLI\tdrive ls\n  $ CLI --help\nCLI\n";
    writeFileSync(example, skill.replaceAll("CLI", "la"));
    const python = join(cwd, "../src/example.py");
    const docstring = '"""Run `CLI threads list`, ``CLI\n    drive`` or `CLI\t--help`.\nla drive ls\n"""\nla = 1\n';
    writeFileSync(python, docstring.replaceAll("CLI", "la"));
    writeFileSync(join(cwd, "other.json"), JSON.stringify({ ...fixture, ...alternate, defaultServer: server }));
    execFileSync(process.execPath, ["scripts/configure.mjs", "other.json", "--with-agent"], { cwd, env });
    const grammar = readFileSync(join(utils, "laGrammar.generated.ts"), "utf8");
    expect(grammar).toContain('LA_AGENT_COMMAND = "quillbox"');
    expect(grammar).toContain(`LA_PROGRAMS: readonly string[] = ${JSON.stringify(["quillbox", ...(alternate.aliases ?? [])])}`);
    expect(readFileSync(example, "utf8")).toBe(skill.replaceAll("CLI", "quillbox"));
    expect(readFileSync(python, "utf8")).toBe(docstring.replaceAll("CLI", "quillbox"));
  }
  execFileSync(process.execPath, ["build.mjs"], { cwd, env });
  const pkg = JSON.parse(readFileSync(join(cwd, "package.json"), "utf8"));
  expect(pkg.name).toBe(alternate ? fixture.packageName : "langalpha");
  expect(Object.keys(pkg.bin).sort()).toEqual(alternate ? ["quillbox", ...(alternate.aliases ?? [])].sort() : ["la", "langalpha"]);
  for (const [name, path] of Object.entries<string>(pkg.bin)) symlinkSync(join(cwd, path), join(root, name));
  return cwd;
}

function run(root: string, command: string, args: string[], env: NodeJS.ProcessEnv = {}, input = "") {
  return new Promise<string>((done, fail) => {
    const child = execFile(process.execPath, [join(root, command), ...args], {
      cwd: root, env: { HOME: root, XDG_CONFIG_HOME: join(root, "profiles"), ...env },
    }, (error, stdout, stderr) => error ? fail(new Error(stderr)) : done(stdout));
    child.stdin!.end(input);
  });
}

it("uses only packaged names in help, usage errors and the sandbox shim", async () => {
  const root = home();
  const cwd = build(root, "https://example.test", { aliases: ["qbx"] });
  const help = await run(root, "qbx", ["--help"], { LANGALPHA_CLI_NAME: "la" });
  expect(help).toContain("Quill Box from the command line");
  expect(help).toContain("Usage: qbx ");
  expect(help).toContain("QUILLBOX_CLI_TOKEN_FILE");
  expect(help).not.toMatch(/langalpha|\bla\b/i);
  // The deployment a job runs for names the product, whoever packaged the CLI.
  expect(await run(root, "qbx", ["--help"], { LANGALPHA_PRODUCT_NAME: "Acme" })).toMatch(/^qbx \S+: Acme from the command line\n/);
  await expect(run(root, "quillbox", ["threads", "show"])).rejects.toThrow("Usage: quillbox threads show");
  const bogus = await run(root, "quillbox", ["--help"], { QUILLBOX_CLI_NAME: "qbx-extra" });
  expect(bogus).toContain("Usage: quillbox ");
  const bin = join(cwd, "dist/bin");
  mkdirSync(bin);
  cpSync(join(cwd, "sandbox/shim"), join(bin, "qbx"));
  cpSync("sandbox/shim", join(bin, "la"));
  expect(() => execFileSync("sh", [join(bin, "la"), "whoami"], {
    env: { PATH: process.env.PATH, LANGALPHA_SANDBOX_CLI: "quillbox" }, stdio: "pipe",
  })).toThrow("configured CLI");
  for (const node of ["", process.execPath]) {
    const out = execFileSync("sh", [join(bin, "qbx"), "drive", "put", "--help"], {
      encoding: "utf8", env: { PATH: process.env.PATH, LANGALPHA_NODE: node },
    });
    expect(out).toContain("Usage: qbx drive put");
    expect(out).toContain("qbx drive spaces");
  }
});

it("rejects a stale bundle even if its command, display name and version match", () => {
  const root = home();
  const cwd = build(root, "https://example.test", {});
  const manifest = join(cwd, "sandbox/identity.json");
  const changed = { ...JSON.parse(readFileSync(manifest, "utf8")), namespace: "newbox" };
  writeFileSync(manifest, JSON.stringify(changed));
  expect(() => execFileSync(process.execPath, ["scripts/check-package.mjs"], {
    cwd, env: { PATH: process.env.PATH, HOME: root }, stdio: "pipe",
  })).toThrow("different CLI identity or server");
});

it("isolates both distributions' defaults, tokens, per-server sign-ins, refresh and logout", async () => {
  const root = home();
  const seen: string[] = [];
  const server = createServer(async (req, res) => {
    res.setHeader("content-type", "application/json");
    seen.push(`${req.url} ${req.headers.authorization ?? "anonymous"}`);
    if (req.url?.endsWith("/auth/cli")) res.end(JSON.stringify({ auth_required: true, personal_access_tokens: true }));
    else if (req.url === "/refresh") {
      let form = "";
      for await (const chunk of req) form += chunk;
      seen.push(new URLSearchParams(form).get("refresh_token")!);
      res.end(JSON.stringify({ access_token: "fresh", refresh_token: "rotated" }));
    } else res.end("{}");
  });
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  try {
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    build(root, base + "/oss");
    build(root, base + "/alt", {});
    const other = (args: string[], env?: NodeJS.ProcessEnv, stdin?: string) => run(root, "quillbox", args, env, stdin);
    expect(await other(["--help"])).not.toMatch(/Aliases:|short name/);
    await expect(other(["whoami", "--server", "http://outside.invalid", "--token", "test"], {
      LANGALPHA_ALLOW_HTTP: "1",
    })).rejects.toThrow("QUILLBOX_CLI_ALLOW_HTTP=1");
    const paired = { QUILLBOX_CLI_URL: base + "/first", QUILLBOX_CLI_TOKEN: "paired" };
    await other(["whoami", "--server", base + "/second"], paired);
    expect(seen.at(-1)).toBe("/second/api/v1/auth/principal anonymous");
    await other(["whoami", "--server", base, "--token", "direct"], paired);
    expect(seen.at(-1)).toBe("/api/v1/auth/principal Bearer direct");
    const shared = base + "/login";
    const login = ["login", "--server", shared, "--with-token"];
    await run(root, "la", login, {}, "la_pat_one");
    const oss = join(root, "profiles/langalpha/credentials.json");
    const original = readFileSync(oss, "utf8");
    const foreign = { QUILLBOX_TOKEN: "unrelated", QUILLBOX_URL: shared, LANGALPHA_URL: shared, LANGALPHA_TOKEN: "foreign", LANGALPHA_TOKEN_FILE: "missing" };
    await other(["whoami"], foreign);
    expect(seen.at(-1)).toBe("/alt/api/v1/auth/principal anonymous");
    await other(login, { XDG_CONFIG_HOME: "relative", ...foreign }, "la_pat_home");
    const homeStore = join(root, ".config/langalpha/cli/quillbox/credentials.json");
    expect(JSON.parse(readFileSync(homeStore, "utf8")).servers[shared].token).toBe("la_pat_home");
    await other(["whoami"], foreign);
    expect(seen.at(-1)).toBe("/alt/api/v1/auth/principal anonymous");
    await other(login, foreign, "la_pat_two");
    await other(["whoami"], foreign);
    expect(seen.at(-1)).toBe("/login/api/v1/auth/principal Bearer la_pat_two");
    await run(root, "langalpha", ["whoami"], { QUILLBOX_CLI_TOKEN: "foreign", QUILLBOX_CLI_URL: base });
    expect(seen.at(-1)).toBe("/login/api/v1/auth/principal Bearer la_pat_one");
    await other(["whoami", "--server", base]);
    expect(seen.at(-1)).toBe("/api/v1/auth/principal anonymous");
    const file = join(root, "token");
    writeFileSync(file, JSON.stringify({ base_url: base, token: "computer" }));
    const env = { QUILLBOX_CLI_TOKEN_FILE: file, ...foreign };
    const job = { ...env, LANGALPHA_SANDBOX_CLI: "quillbox", QUILLBOX_CLI_TOKEN: "personal", QUILLBOX_CLI_URL: shared };
    await expect(run(root, "la", ["whoami"], job)).rejects.toThrow("configured CLI");
    await expect(run(root, "la", ["logout"], job)).rejects.toThrow("personal sign-ins");
    await expect(other(["logout"], job)).rejects.toThrow("personal sign-ins");
    await expect(other(["whoami"], { ...job, QUILLBOX_CLI_TOKEN_FILE: "" })).rejects.toThrow("needs QUILLBOX_CLI_TOKEN_FILE");
    await other(["whoami"], job);
    expect(seen.at(-1)).toBe("/api/v1/auth/principal Bearer computer");
    const before = seen.length;
    await expect(other(["whoami", "--token", "direct"], job)).rejects.toThrow("--token requires --server");
    await expect(other(["whoami", "--token", "direct"], {
      ...job, QUILLBOX_CLI_URL: "", QUILLBOX_CLI_TOKEN_FILE: "",
    })).rejects.toThrow("--token requires --server");
    expect(seen).toHaveLength(before);
    await other(["whoami", "--token", "direct", "--server", shared], { ...job, QUILLBOX_CLI_TOKEN_FILE: "" });
    expect(seen.at(-1)).toBe("/login/api/v1/auth/principal Bearer direct");
    await other(["whoami"], env);
    expect(seen.at(-1)).toBe("/api/v1/auth/principal Bearer computer");
    await expect(other(["whoami", "--server", shared], env)).rejects.toThrow("holds a token for");
    await expect(other(["whoami", "--server", "https://wrong.invalid"], env)).rejects.toThrow("holds a token for");
    await expect(other(["whoami"], { QUILLBOX_CLI_TOKEN_FILE: "missing" })).rejects.toThrow("holds no token");
    await other(["whoami"], { ...env, QUILLBOX_CLI_URL: base, QUILLBOX_CLI_TOKEN: "env" });
    expect(seen.at(-1)).toBe("/api/v1/auth/principal Bearer env");
    await other(["whoami", "--token", "flag", "--server", base], { ...env, QUILLBOX_CLI_TOKEN: "env" });
    expect(seen.at(-1)).toBe("/api/v1/auth/principal Bearer flag");
    const profile = join(root, "profiles/langalpha/cli/quillbox/credentials.json");
    writeFileSync(profile, JSON.stringify({ current: shared, servers: { [shared]: {
      kind: "oauth", access_token: "old", expires_at: 0, refresh_token: "refresh-other",
      client_id: "test", token_endpoint: base + "/refresh",
    } } }));
    await other(["whoami"], foreign);
    expect(seen.slice(-2)).toEqual(["refresh-other", "/login/api/v1/auth/principal Bearer fresh"]);
    expect(JSON.parse(readFileSync(profile, "utf8")).servers[shared].refresh_token).toBe("rotated");
    await other(["logout"], foreign);
    expect(JSON.parse(readFileSync(profile, "utf8"))).toEqual({ servers: {} });
    expect(readFileSync(oss, "utf8")).toBe(original);
    await run(root, "langalpha", ["logout"]);
    await run(root, "la", ["whoami"]);
    expect(seen.at(-1)).toBe("/oss/api/v1/auth/principal anonymous");
  } finally {
    server.close();
  }
}, 20_000);
