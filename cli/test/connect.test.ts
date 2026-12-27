import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { Exit, CliError } from "../src/errors.js";
import { Api } from "../src/http.js";
import { deviceLogin } from "../src/login.js";
import type { Credential } from "../src/credentials.js";

const OLD = "SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU";
const READY = {
  status: "ready",
  target: { host: "box", port: 22, username: "me", tunnel_id: "t1" },
  probe: { host_key: "ssh-ed25519 AAAA", supported: true, problems: [], suggested_root_dir: "/home/me/langalpha" },
};
let home: string;
const { platform, getuid } = Object.getOwnPropertyDescriptors(process);
const real = { platform: platform!, ...(getuid && { getuid }) };

vi.mock("node:child_process", async (real) => ({
  ...(await real<typeof import("node:child_process")>()),
  spawnSync: () => ({ status: 0 }),
}));
vi.mock("node:os", async (real) => ({ ...(await real<typeof import("node:os")>()), homedir: () => home }));
const { connect } = await import("../src/commands/connect.js");

interface Server {
  computers?: unknown[];
  script: string;
  /** What the pairing reads as after each run of the script. */
  pairing: unknown[];
  create?: (body: { name?: string }) => unknown;
}

function api({ computers = [], script, pairing, create = () => ({ name: "box" }) }: Server) {
  const sent: [string, string, unknown][] = [];
  const json = async (method: string, path: string, opts: { body?: unknown } = {}) => {
    sent.push([method, path, opts.body]);
    if (path === "/api/v1/auth/cli") return { auth_required: false };
    if (path.endsWith("/pairings")) return { token: "tok", linux_helper_command: "curl | sh" };
    if (path.includes("/pairings/")) return pairing.shift();
    return method === "GET" ? { computers } : create(opts.body as { name?: string });
  };
  const send = async () => new Response(script);
  return { api: { baseUrl: "https://app.test", json, send } as unknown as Api, sent };
}

async function run(server: Server, flags: [string, string | true][] = [], baseUrl = "https://app.test") {
  const out = vi.spyOn(process.stdout, "write").mockReturnValue(true);
  const err = vi.spyOn(process.stderr, "write").mockReturnValue(true);
  const { api: made, sent } = api(server);
  const a = Object.assign(made, { baseUrl });
  const args = new Args(new Map<string, string | number | true>([["yes", true], ...flags]), new Map());
  const failed = await connect.run({ api: a, args, json: false }).then(() => undefined, (e: CliError) => e);
  const text = (m: { mock: { calls: unknown[][] } }) => m.mock.calls.map(([t]) => String(t)).join("");
  return { failed, sent, out: text(out), err: text(err) };
}

beforeEach(() => {
  home = mkdtempSync(join(tmpdir(), "connect-"));
  // As on the machines this runs on, whichever one runs the tests.
  for (const [key, value] of Object.entries({ platform: "linux", getuid: () => 1000 })) {
    Object.defineProperty(process, key, { value, configurable: true });
  }
});
afterEach(() => {
  Object.defineProperties(process, real);
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  rmSync(home, { recursive: true, force: true });
});

describe("connect", () => {
  it("runs the server's installer, then adds the machine it reached", async () => {
    const { failed, sent, out, err } = await run({
      script: 'echo "langalpha-helper 0.6.2"; test "$LANGALPHA_INSTALLER_CALLER" = cli',
      pairing: [READY],
    });
    expect(failed).toBeUndefined();
    expect(sent.at(-1)).toEqual(["POST", "/api/v1/computers", {
      kind: "ssh",
      name: undefined,
      ssh: { ...READY.target, host_key: "ssh-ed25519 AAAA", root_dir: "/home/me/langalpha" },
    }]);
    expect(out).toBe("Added this computer as box. Open https://app.test to use it.\n");
    expect(err).toContain("langalpha-helper 0.6.2");
  });

  it("leaves a machine that is one of the account's computers as it is", async () => {
    const state = join(home, ".langalpha/helpers/tunnel-12345678/state");
    mkdirSync(state, { recursive: true });
    writeFileSync(join(state, "state"), `state=connected\nfingerprint=${OLD}\n`);
    const mine = (tunnel_connected: boolean) => ({ name: "box", ssh: { fingerprint: OLD, tunnel_connected } });
    const live = await run({ computers: [mine(true)], script: "exit 9", pairing: [] });
    expect(live.failed).toBeUndefined();
    expect(live.out).toContain("already added as box");
    vi.restoreAllMocks();
    const away = await run({ computers: [mine(false)], script: "exit 9", pairing: [] });
    expect(away.failed).toMatchObject({ code: Exit.conflict, message: expect.stringContaining("choose Reconnect") });
    for (const { sent } of [live, away]) expect(sent.some(([method]) => method === "POST")).toBe(false);
  });

  it("goes nowhere near a server a sign-in may not reach in the clear", async () => {
    const { failed, sent } = await run({ script: "exit 9", pairing: [] }, [], "http://app.example.com");
    expect(failed).toMatchObject({ code: Exit.auth, message: expect.stringContaining("plain http") });
    expect(sent).toEqual([]);
  });

  it("replaces a connection that is no computer of the account only when someone is there to say so", async () => {
    vi.stubEnv("LANGALPHA_PAIR_AGAIN", "yes");
    const { failed, sent } = await run({ script: 'test "$LANGALPHA_PAIR_AGAIN" = yes || exit 3', pairing: [READY] });
    expect(failed).toMatchObject({ code: Exit.conflict, message: expect.stringContaining("no computer in your account uses it") });
    expect(sent.some(([method, path]) => method === "POST" && path === "/api/v1/computers")).toBe(false);
  });

  it("says why the installer stopped, in the server's words where it has them", async () => {
    const script = 'echo "Created symlink x" >&2; echo "Another installation is running." >&2; exit 1';
    expect((await run({ script, pairing: [{ status: "waiting" }] })).failed!.message).toBe("Another installation is running.");
    vi.restoreAllMocks();
    const refused = { status: "failed", error: { code: "x", message: "The machine refused the key." } };
    expect((await run({ script, pairing: [refused] })).failed!.message).toBe("The machine refused the key.");
    vi.restoreAllMocks();
    // Reached by the server, yet the helper could not keep the pairing.
    const half = await run({ script, pairing: [READY] });
    expect(half.failed!.message).toBe("Another installation is running.");
    expect(half.sent.at(-1)![0]).toBe("GET");
  });

  it("says a computer that could not be added is left connected", async () => {
    const create = () => { throw new CliError("That folder already holds files.", Exit.conflict, { status: 409, reason: "folder" }); };
    const { failed } = await run({ script: "true", pairing: [READY], create });
    expect(failed).toMatchObject({ code: Exit.conflict, status: 409, reason: "folder" });
    expect(failed!.message).toMatch(/already holds files\.\nThe helper is connected, but adding the computer did not finish/);
  });

  it("adds the machine under another name when the one given is taken", async () => {
    const names: (string | undefined)[] = [];
    const { failed, out } = await run({
      script: "true",
      pairing: [READY],
      create: ({ name }) => {
        names.push(name);
        if (name) throw new CliError("taken", Exit.conflict, { status: 409, reason: "name_taken" });
        return { name: "box-2" };
      },
    }, [["name", " box "]]);
    expect(failed).toBeUndefined();
    expect(names).toEqual(["box", undefined]);
    expect(out).toContain("as box-2");
  });
});

describe("whose computer it becomes", () => {
  const ISSUER = "https://issuer.test";
  const signIn = { auth_required: true, issuer: ISSUER, client_id: "cli", scopes: [] };
  const issuer = (device: boolean) => async (url: URL) => Response.json(
    url.pathname === "/t" ? { access_token: "approved" }
      : url.pathname === "/d" ? { device_code: "dc", user_code: "A", verification_uri: ISSUER, interval: 0.001 }
        : { issuer: ISSUER, authorization_endpoint: `${ISSUER}/a`, token_endpoint: `${ISSUER}/t`, ...(device && { device_authorization_endpoint: `${ISSUER}/d` }) });

  /** The token the account's computers are listed with. */
  async function listedWith(credential: Partial<Credential>, device = true) {
    const listed: (string | null)[] = [];
    vi.stubGlobal("fetch", async (input: URL | string, init: RequestInit = {}) => {
      const url = new URL(input);
      if (url.origin === ISSUER) return issuer(device)(url);
      if (url.pathname.endsWith("/auth/cli")) return Response.json(signIn);
      listed.push(new Headers(init.headers).get("authorization"));
      return Response.json({ detail: "stop here" }, { status: 400 });
    });
    vi.spyOn(process.stderr, "write").mockReturnValue(true);
    const api = new Api({ baseUrl: "https://app.test", token: async () => undefined, renew: async () => false, ...credential });
    const failed = await connect.run({ api, args: new Args(new Map([["yes", true]]), new Map()), json: false }).then(() => undefined, (e: CliError) => e);
    return { listed, failed };
  }
  const token = async () => "here";

  it("is whoever approves the sign-in, not whoever signed in here before", async () => {
    expect((await listedWith({ token, saved: true })).listed).toEqual(["Bearer approved"]);
  });

  it("is the token's where one was named for this run", async () => {
    expect((await listedWith({ token })).listed).toEqual(["Bearer here"]);
  });

  it("falls back on a saved sign-in only where there is no other", async () => {
    expect((await listedWith({ token, saved: true }, false)).listed).toEqual(["Bearer here"]);
    const { listed, failed } = await listedWith({}, false);
    expect(listed).toEqual([]);
    expect(failed!.message).toContain("login --server https://app.test");
  });
});

describe("signing in from another device", () => {
  const ISSUER = "https://issuer.test";
  const meta = { issuer: ISSUER, authorization_endpoint: `${ISSUER}/a`, token_endpoint: `${ISSUER}/t`, device_authorization_endpoint: `${ISSUER}/d` };
  const started = { device_code: "dc", user_code: "ABCD-EFGH", verification_uri: `${ISSUER}/device`, interval: 0.001, expires_in: 60 };

  it("waits through the user's approval and a dropped network, and asks for no refresh token", async () => {
    const answers: (() => Response)[] = [
      () => Response.json({ error: "authorization_pending" }, { status: 400 }),
      () => { throw new TypeError("fetch failed"); },
      // Dropped once the answer had begun.
      () => new Response(new ReadableStream({ start: (c) => c.error(new TypeError("terminated")) })),
      () => Response.json({ access_token: "at" }),
    ];
    let asked: URLSearchParams | undefined;
    vi.stubGlobal("fetch", async (url: URL, init: RequestInit) => {
      if (url.pathname === "/d") asked = init.body as URLSearchParams;
      return url.pathname === "/t" ? answers.shift()!() : Response.json(url.pathname === "/d" ? started : meta);
    });
    const said: string[] = [];
    expect(await deviceLogin({ issuer: ISSUER, clientId: "cli" }, (line) => said.push(line))).toBe("at");
    expect(asked!.get("scope")).toBe("openid profile email");
    expect(said.join()).toMatch(/issuer\.test\/device[\s\S]*ABCD-EFGH/);
  });

  it("stops when the user says no, and where the issuer has no such sign-in", async () => {
    vi.stubGlobal("fetch", async (url: URL) =>
      url.pathname === "/t" ? Response.json({ error: "access_denied" }, { status: 400 }) : Response.json(url.pathname === "/d" ? started : meta));
    await expect(deviceLogin({ issuer: ISSUER, clientId: "cli" }, () => {})).rejects.toMatchObject({ reason: "access_denied" });
    vi.stubGlobal("fetch", async () => Response.json({ ...meta, device_authorization_endpoint: undefined }));
    expect(await deviceLogin({ issuer: ISSUER, clientId: "cli" }, () => {})).toBeUndefined();
  });
});
