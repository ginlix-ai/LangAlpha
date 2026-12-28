import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { build } from "esbuild";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { auth } from "../src/commands/auth.js";
import { exchange, requireSecretSafe, resetPlainHttpWarning, resolveCredential, secretSafe } from "../src/credentials.js";
import { Api } from "../src/http.js";
import { browserLogin } from "../src/login.js";
import { forgetLogin, type OAuthLogin, readStore, saveLogin, selectServer } from "../src/store.js";

let dir: string;
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "la-"));
  process.env.XDG_CONFIG_HOME = dir;
});
afterEach(() => {
  vi.unstubAllGlobals();
});

describe("resolveCredential", () => {
  it("prefers the flag, then the env token, then the computer's file", async () => {
    const file = join(dir, "t.json");
    writeFileSync(file, JSON.stringify({ token: "lac1.file", base_url: "http://box:8000/" }));
    const env = { LANGALPHA_TOKEN_FILE: file };
    expect(await resolveCredential({ token: "flag", env }).token()).toBe("flag");
    expect(await resolveCredential({ env: { ...env, LANGALPHA_TOKEN: "envtok" } }).token()).toBe("envtok");
    const fromFile = resolveCredential({ env });
    expect(fromFile.loginHint).toBeUndefined();
    expect(fromFile.baseUrl).toBe("http://box:8000");
    expect(await fromFile.token()).toBe("lac1.file");
  });

  it("uses only the selected server's credentials when overriding a URL and token pair", async () => {
    const env = { LANGALPHA_URL: "https://one.test/root/", LANGALPHA_TOKEN: "first" };
    const server = "https://two.test";
    await saveLogin(server, { kind: "pat", token: "second" }, { select: true });
    expect(await resolveCredential({ env, server }).token()).toBe("second");
    expect(await resolveCredential({ env, server: "https://ONE.test:443/root" }).token()).toBe("first");
    expect(await resolveCredential({ env, server: "https://one.test/other" }).token()).toBeUndefined();
    expect(await resolveCredential({ env, server, token: "flag" }).token()).toBe("flag");
  });

  it("offers the rewritten token after a 401, and only a different one", async () => {
    const file = join(dir, "t.json");
    writeFileSync(file, JSON.stringify({ token: "old", base_url: "http://box:8000" }));
    const cred = resolveCredential({ env: { LANGALPHA_TOKEN_FILE: file } });
    await cred.token();
    expect(await cred.renew()).toBe(false);
    writeFileSync(file, JSON.stringify({ token: "new", base_url: "http://box:8000" }));
    expect(await cred.renew()).toBe(true);
    expect(await cred.token()).toBe("new");
  });

  it("refuses a rotated computer token if the file changes servers or loses the binding", async () => {
    const file = join(dir, "token.json");
    writeFileSync(file, JSON.stringify({ token: "first", base_url: "https://one.test" }));
    const cred = resolveCredential({ env: { LANGALPHA_TOKEN_FILE: file } });
    for (const base_url of ["https://two.test", "https://one.test/other", undefined]) {
      writeFileSync(file, JSON.stringify({ token: "second", base_url }));
      await expect(cred.renew()).rejects.toThrow("no longer holds a token");
      await expect(cred.token()).rejects.toThrow("no longer holds a token");
    }
    rmSync(file);
    await expect(cred.token()).rejects.toThrow("no longer holds a token");
    await expect(cred.renew()).rejects.toThrow("no longer holds a token");
  });

  it("keeps a token file's token on the server it was issued for", async () => {
    const file = join(dir, "t.json");
    writeFileSync(file, JSON.stringify({ token: "lac1.file", base_url: "http://box:8000" }));
    const env = { LANGALPHA_TOKEN_FILE: file };
    expect(() => resolveCredential({ server: "https://elsewhere.test", env })).toThrow(/not https:\/\/elsewhere.test/);
    expect(() => resolveCredential({ env: { ...env, LANGALPHA_URL: "http://box:9000" } })).toThrow(/holds a token for/);
    expect(resolveCredential({ server: "http://box:8000/", env }).baseUrl).toBe("http://box:8000");
    // An empty LANGALPHA_URL, as a .env line with no value, names no server.
    expect(resolveCredential({ env: { ...env, LANGALPHA_URL: "" } }).baseUrl).toBe("http://box:8000");
    expect(resolveCredential({ env: { LANGALPHA_URL: "" } }).baseUrl).toBe("http://localhost:8000");
  });

  it("never falls back to the person's sign-in where the token file is set", async () => {
    await saveLogin("http://mine.test", { kind: "pat", token: "la_pat_mine" }, { select: true });
    expect(() => resolveCredential({ env: { LANGALPHA_TOKEN_FILE: join(dir, "missing.json") } })).toThrow(/holds no token/);
    const nameless = join(dir, "t.json");
    writeFileSync(nameless, JSON.stringify({ token: "lac1.file" }));
    // Nor sends the computer's token to the server that sign-in names.
    expect(() => resolveCredential({ env: { LANGALPHA_TOKEN_FILE: nameless } })).toThrow(/names no server/);
    const named = resolveCredential({ server: "http://box:8000", env: { LANGALPHA_TOKEN_FILE: nameless } });
    expect(named.baseUrl).toBe("http://box:8000");
    expect(await named.token()).toBe("lac1.file");
  });
});

describe("a token over plain http", () => {
  it("goes to this machine and to a private network", () => {
    for (const url of ["https://la.example.test", "http://localhost:8000", "http://127.0.0.1:8000", "http://127.1", "http://[::1]:8000", "http://app.localhost"]) {
      expect(secretSafe(url, {}), url).toBe(true);
    }
    for (const url of ["http://lan.test:8000", "http://localhost.evil.test", "http://127.0.0.1.evil.test", "http://[::2]", "ftp://x.test", "not a url"]) {
      expect(secretSafe(url, {}), url).toBe(false);
    }
  });

  it("goes to a private-network host and no other", () => {
    const allowed = [
      "http://10.0.0.1",
      "http://10.255.255.255:8000",
      "http://172.16.0.1",
      "http://172.31.255.255",
      "http://192.168.1.5:8000",
      "http://100.64.0.1",
      "http://100.127.255.255",
      "http://myserver",
      "http://myserver:8000",
      "http://backend:8000",
      "http://foo.local",
      "http://nas.lan",
      "http://db.internal",
      "http://box.home.arpa",
      "http://foo.ts.net",
      "http://FOO.TS.NET",
      "http://[fd00::1]",
      "http://[fc00::1]:8000",
      "http://[fdab:cd::1]",
    ];
    for (const url of allowed) expect(secretSafe(url, {}), url).toBe(true);
    const refused = [
      "http://172.15.0.1",
      "http://172.32.0.1",
      "http://100.63.0.1",
      "http://100.128.0.1",
      "http://192.169.0.1",
      "http://11.0.0.1",
      "http://169.254.169.254",
      "http://8.8.8.8",
      "http://example.com",
      "http://example.com.local.evil.test",
      "http://notlocal.example",
      "http://[fe80::1]",
      "http://[fe00::1]",
      "http://[2001:db8::1]",
      "http://[::ffff:10.0.0.1]",
    ];
    for (const url of refused) expect(secretSafe(url, {}), url).toBe(false);
  });

  it("goes to any host when LANGALPHA_ALLOW_HTTP is 1 or true", () => {
    for (const value of ["1", "true"]) expect(secretSafe("http://example.com", { LANGALPHA_ALLOW_HTTP: value })).toBe(true);
    for (const value of ["", "0", "false", "yes"]) expect(secretSafe("http://example.com", { LANGALPHA_ALLOW_HTTP: value })).toBe(false);
    expect(secretSafe("ftp://example.com", { LANGALPHA_ALLOW_HTTP: "1" })).toBe(false);
  });

  describe("the warning", () => {
    const stderr = (tty: boolean) => {
      const write = vi.spyOn(process.stderr, "write").mockReturnValue(true);
      process.stderr.isTTY = tty;
      return write;
    };
    const wasTTY = process.stderr.isTTY;
    beforeEach(() => resetPlainHttpWarning());
    afterEach(() => {
      vi.restoreAllMocks();
      process.stderr.isTTY = wasTTY;
    });

    it("is written once, to a terminal, for a host that is not this machine", () => {
      const write = stderr(true);
      requireSecretSafe("http://192.168.1.5:8000/api");
      requireSecretSafe("http://myserver:8000");
      expect(write.mock.calls).toEqual([["http://192.168.1.5:8000 is plain http: your login crosses the network unencrypted.\n"]]);
    });

    it("is not written when stderr is not a terminal, nor for loopback or https", () => {
      let write = stderr(false);
      requireSecretSafe("http://192.168.1.5:8000");
      expect(write).not.toHaveBeenCalled();
      vi.restoreAllMocks();
      write = stderr(true);
      requireSecretSafe("http://localhost:8000");
      requireSecretSafe("https://la.example.test");
      expect(write).not.toHaveBeenCalled();
    });
  });

  it("goes to a public host only with LANGALPHA_ALLOW_HTTP, and the refusal says so", async () => {
    await expect(resolveCredential({ server: "http://example.com", token: "t", env: {} }).token()).rejects.toThrow(
      /Use the https address \(https:\/\/example.com\), or set LANGALPHA_ALLOW_HTTP=1 to send it anyway/,
    );
    const prev = process.env.LANGALPHA_ALLOW_HTTP;
    process.env.LANGALPHA_ALLOW_HTTP = "1";
    try {
      expect(await resolveCredential({ server: "http://example.com", token: "t", env: {} }).token()).toBe("t");
    } finally {
      if (prev === undefined) delete process.env.LANGALPHA_ALLOW_HTTP;
      else process.env.LANGALPHA_ALLOW_HTTP = prev;
    }
  });

  it("goes to a loopback address however the URL writes it", () => {
    // URL rewrites the host first: [0:0::1] to [::1], 0x7f.1 to 127.0.0.1, [::ffff:127.0.0.1] to [::ffff:7f00:1].
    const loopback = [
      "http://LOCALHOST:8000",
      "http://[0:0::1]",
      "http://[0:0:0:0:0:0:0:1]:8000",
      "http://0x7f.1",
      "http://2130706433",
      "http://127.255.255.254",
      "http://[::ffff:127.0.0.1]:8000",
      "http://[::ffff:7f00:1]",
      "http://[::ffff:7fff:fffe]",
    ];
    for (const url of loopback) expect(secretSafe(url), url).toBe(true);
    const elsewhere = [
      "http://[::ffff:10.0.0.1]",
      "http://[::ffff:8000:1]",
      "http://[::127.0.0.1]",
      "http://[64:ff9b::7f00:1]",
      "http://[fe80::1]",
      "http://[fe80::1%25lo0]",
      "http://[::]",
      "http://0.0.0.0",
      "http://::1:8000",
      "http://localhost.",
      "http://[::1].evil.test",
    ];
    for (const url of elsewhere) expect(secretSafe(url), url).toBe(false);
  });

  it("is refused for a public host given by a flag, an env token or a saved sign-in, though the server can still be signed out of", async () => {
    await expect(resolveCredential({ server: "http://lan.test:8000", token: "t", env: {} }).token()).rejects.toThrow(/plain http to a host outside your private network/);
    await expect(resolveCredential({ env: { LANGALPHA_URL: "http://lan.test:8000", LANGALPHA_TOKEN: "t" } }).token()).rejects.toThrow(/plain http to a host outside your private network/);
    await saveLogin("http://lan.test:8000", { kind: "pat", token: "la_pat_lan" }, { select: true });
    const saved = resolveCredential({ env: {} });
    expect(saved.baseUrl).toBe("http://lan.test:8000");
    await expect(saved.token()).rejects.toThrow(/plain http to a host outside your private network/);
    expect(await forgetLogin("http://lan.test:8000")).toBe(true);
    expect(await resolveCredential({ server: "http://localhost:8000", token: "t", env: {} }).token()).toBe("t");
  });

  it("is still sent to the address a computer's token file names", async () => {
    const file = join(dir, "t.json");
    writeFileSync(file, JSON.stringify({ token: "lac1.file", base_url: "http://backend.internal:8000" }));
    expect(await resolveCredential({ env: { LANGALPHA_TOKEN_FILE: file } }).token()).toBe("lac1.file");
  });

  it("is never asked for by login", async () => {
    const login = auth.find((c) => c.words[0] === "login")!;
    const fetch = vi.fn(async () => Response.json({ auth_required: true, issuer: null, client_id: null, personal_access_tokens: true }));
    vi.stubGlobal("fetch", fetch);
    const credential = { baseUrl: "http://lan.test:8000", token: async () => undefined, renew: async () => false };
    await expect(login.run({ api: new Api(credential), args: { has: () => false } as never, json: false })).rejects.toThrow(/plain http to a host outside your private network/);
    expect(fetch).toHaveBeenCalledTimes(1);
  });
});

describe("the stored sign-ins", () => {
  it("are written owner-only to a new file, never through a link at its temporary name", async () => {
    const victim = join(dir, "victim");
    writeFileSync(victim, "keep me\n", { mode: 0o644 });
    mkdirSync(join(dir, "langalpha"), { recursive: true });
    symlinkSync(victim, join(dir, "langalpha", `credentials.json.${process.pid}.tmp`));
    await saveLogin("https://la.test", { kind: "pat", token: "la_pat_x" }, { select: true });
    expect(readFileSync(victim, "utf8")).toBe("keep me\n");
    expect(statSync(victim).mode & 0o777).toBe(0o644);
    const path = join(dir, "langalpha", "credentials.json");
    expect(statSync(path).mode & 0o777).toBe(0o600);
    expect(statSync(join(dir, "langalpha")).mode & 0o777).toBe(0o700);
    expect(readStore().servers["https://la.test"]).toEqual({ kind: "pat", token: "la_pat_x" });
  });
});

describe("the plain-http refusal", () => {
  it("names the https address and does not talk of sign-in", () => {
    expect(() => requireSecretSafe("http://lan.test:8000/api")).toThrow(
      "http://lan.test:8000/api is plain http to a host outside your private network, so the saved login is not sent to it. Use the https address (https://lan.test:8000), or set LANGALPHA_ALLOW_HTTP=1 to send it anyway.",
    );
  });
});

describe("sign-in discovery behind a redirect", () => {
  it("says where the server redirected, not that the settings are unreadable", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response(null, { status: 302, headers: { location: "https://www.issuer.test/x?y=1" } })));
    await expect(browserLogin("https://issuer.test", { issuer: "https://issuer.test", clientId: "cli" }, false)).rejects.toThrow(
      "The server at https://issuer.test redirected to https://www.issuer.test. If that is the right address, run the command again with it.",
    );
  });
});

describe("the token exchange", () => {
  it("sends no code or refresh token in the clear, nor after a redirect to another host", async () => {
    const fetch = vi.fn(async () => new Response(null, { status: 307, headers: { location: "https://elsewhere.test/token" } }));
    vi.stubGlobal("fetch", fetch);
    await expect(exchange("http://issuer.test/token", "cli", { grant_type: "refresh_token", refresh_token: "r" })).rejects.toThrow(/plain http to a host outside your private network/);
    expect(fetch).not.toHaveBeenCalled();
    await expect(exchange("https://issuer.test/token", "cli", { grant_type: "refresh_token", refresh_token: "r" })).rejects.toThrow(/redirected to https:\/\/elsewhere.test\./);
    expect(fetch).toHaveBeenCalledTimes(1);
  });

  it("takes an answer cut off on the way for the network's fault, not the issuer's", async () => {
    vi.stubGlobal("fetch", async () => new Response(new ReadableStream({ start: (c) => c.error(new TypeError("terminated")) })));
    await expect(exchange("https://issuer.test/token", "cli", { grant_type: "refresh_token", refresh_token: "r" })).rejects.toMatchObject({ reason: "unreachable" });
  });
});

describe("the default server", () => {
  const HOSTED = "https://hosted.example.test";

  it("is a local server in a build from source", () => {
    const cred = resolveCredential({ env: {} });
    expect(cred.baseUrl).toBe("http://localhost:8000");
    expect(cred.fromDefault).toBe(true);
    vi.stubGlobal("__LA_DEFAULT_SERVER__", "");
    expect(resolveCredential({ env: {} }).baseUrl).toBe("http://localhost:8000");
  });

  it("is the one the build defines, trailing slash dropped", () => {
    vi.stubGlobal("__LA_DEFAULT_SERVER__", `${HOSTED}/`);
    const cred = resolveCredential({ env: {} });
    expect(cred.baseUrl).toBe(HOSTED);
    expect(cred.fromDefault).toBe(true);
    expect(resolveCredential({ token: "flag", env: {} })).toMatchObject({ baseUrl: HOSTED, fromDefault: true });
  });

  it("yields to --server, then LANGALPHA_URL, then a saved sign-in", async () => {
    vi.stubGlobal("__LA_DEFAULT_SERVER__", HOSTED);
    await saveLogin("https://saved.test", { kind: "pat", token: "la_pat_saved" }, { select: true });
    const env = { LANGALPHA_URL: "http://env.test" };
    const flag = resolveCredential({ server: "http://flag.test", env });
    expect(flag.baseUrl).toBe("http://flag.test");
    expect(flag.fromDefault).toBe(false);
    const fromEnv = resolveCredential({ env });
    expect(fromEnv.baseUrl).toBe("http://env.test");
    expect(fromEnv.fromDefault).toBe(false);
    const saved = resolveCredential({ env: {} });
    expect(saved.baseUrl).toBe("https://saved.test");
    expect(saved.fromDefault).toBeFalsy();
    expect(await saved.token()).toBe("la_pat_saved");
    expect(resolveCredential({ env: { LANGALPHA_URL: "" } }).baseUrl).toBe("https://saved.test");
  });

  it("is used again once the sign-in is forgotten", async () => {
    vi.stubGlobal("__LA_DEFAULT_SERVER__", HOSTED);
    await saveLogin("http://saved.test", { kind: "pat", token: "la_pat_saved" }, { select: true });
    await forgetLogin("http://saved.test");
    expect(resolveCredential({ env: {} }).baseUrl).toBe(HOSTED);
  });
});

describe("login against an unreachable server", () => {
  const login = auth.find((c) => c.words[0] === "login")!;
  const run = (baseUrl: string, fromDefault: boolean) => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("fetch failed", { cause: new Error("ECONNREFUSED") }))));
    const credential = { baseUrl, fromDefault, token: async () => undefined, renew: async () => false };
    return login.run({ api: new Api(credential), args: { has: () => false } as never, json: false });
  };

  it("says how to name a server when nothing did", async () => {
    await expect(run("https://default.example.test", true)).rejects.toThrow(
      /Cannot reach https:\/\/default.example.test \(ECONNREFUSED\)\nTo use another server, pass --server URL or set LANGALPHA_URL\.$/,
    );
  });

  it("leaves the error alone when the user named the server", async () => {
    await expect(run("https://named.example.test", false)).rejects.toThrow(/^Cannot reach https:\/\/named.example.test \(ECONNREFUSED\)$/);
  });
});

describe("a server that asks no sign-in", () => {
  it("is selected without the sign-in kept for it before", async () => {
    await saveLogin("http://open.test", { kind: "pat", token: "la_pat_old" }, { select: true });
    await selectServer("http://open.test");
    expect(readStore()).toEqual({ current: "http://open.test", servers: {} });
  });
});

describe("an unreadable store", () => {
  it("is none to a reader but never written over", async () => {
    const path = join(dir, "langalpha", "credentials.json");
    mkdirSync(join(dir, "langalpha"), { recursive: true });
    writeFileSync(path, '{"servers": {"http://a.test": {"kind": "pat", "token": "la_pat_a"}}');
    expect(resolveCredential({ token: "flag", env: {} }).baseUrl).toBe("http://localhost:8000");
    await expect(saveLogin("http://b.test", { kind: "pat", token: "la_pat_b" }, { select: true })).rejects.toThrow(/cannot be read/);
    expect(readFileSync(path, "utf8")).toContain("la_pat_a");
  });

  it.each([
    ["whose servers are a list, where a sign-in saved would vanish", '{"servers": []}'],
    ["whose current server is not an address", '{"current": 1, "servers": {}}'],
  ])("includes one %s", async (_, text) => {
    const path = join(dir, "langalpha", "credentials.json");
    mkdirSync(join(dir, "langalpha"), { recursive: true });
    writeFileSync(path, text);
    expect(resolveCredential({ token: "flag", env: {} }).baseUrl).toBe("http://localhost:8000");
    await expect(saveLogin("http://b.test", { kind: "pat", token: "la_pat_b" }, { select: true })).rejects.toThrow(/cannot be read/);
  });
});

describe("refreshing a stored sign-in", () => {
  const SERVER = "https://la.test";
  const expired = (): OAuthLogin => ({
    kind: "oauth",
    access_token: "a0",
    refresh_token: "r0",
    expires_at: Date.now() - 1000,
    token_endpoint: "https://issuer.test/token",
    client_id: "cli",
  });

  /** An issuer whose refresh tokens rotate: each works once. */
  function rotatingIssuer() {
    let n = 0;
    const spent = new Set<string>();
    const fetch = vi.fn(async (_url: string, init: { body: URLSearchParams }) => {
      const token = init.body.get("refresh_token")!;
      if (spent.has(token)) return new Response(JSON.stringify({ error: "invalid_grant" }), { status: 400 });
      spent.add(token);
      await new Promise((r) => setTimeout(r, 30));
      n += 1;
      return Response.json({ access_token: `a${n}`, refresh_token: `r${n}`, expires_in: 3600 });
    });
    vi.stubGlobal("fetch", fetch);
    return fetch;
  }

  it("refreshes once when processes race, and each takes the token the winner saved", async () => {
    await saveLogin(SERVER, expired(), { select: true });
    const fetch = rotatingIssuer();
    // Each credential holds its own copy of the store, as a separate `la` would.
    const racers = [resolveCredential({ env: {} }), resolveCredential({ env: {} }), resolveCredential({ env: {} })];
    const tokens = await Promise.all(racers.map((c) => c.token()));
    expect(tokens).toEqual(["a1", "a1", "a1"]);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(readStore().servers[SERVER]).toMatchObject({ access_token: "a1", refresh_token: "r1" });
    expect(existsSync(join(dir, "langalpha", "credentials.lock"))).toBe(false);
  });

  it("takes over a lock its holder left behind", async () => {
    await saveLogin(SERVER, expired(), { select: true });
    rotatingIssuer();
    const lock = join(dir, "langalpha", "credentials.lock");
    mkdirSync(lock, { recursive: true });
    writeFileSync(join(lock, `${Date.now() - 60_000}.99999.dead`), "");
    expect(await resolveCredential({ env: {} }).token()).toBe("a1");
    expect(existsSync(lock)).toBe(false);
  });

  it("clears a lock file an earlier build left behind", async () => {
    await saveLogin(SERVER, expired(), { select: true });
    rotatingIssuer();
    const lock = join(dir, "langalpha", "credentials.lock");
    writeFileSync(lock, "");
    const past = (Date.now() - 60_000) / 1000;
    utimesSync(lock, past, past);
    expect(await resolveCredential({ env: {} }).token()).toBe("a1");
    expect(existsSync(lock)).toBe(false);
  });

  it("does not write a sign-in back that `la logout` removed during the refresh", async () => {
    await saveLogin(SERVER, expired(), { select: true });
    const fetch = rotatingIssuer();
    const refreshing = resolveCredential({ env: {} }).token();
    await vi.waitFor(() => expect(fetch).toHaveBeenCalled());
    // The logout waits for the refresh's lock, then removes what it saved.
    expect(await forgetLogin(SERVER)).toBe(true);
    expect(await refreshing).toBe("a1");
    expect(readStore().servers[SERVER]).toBeUndefined();
  });

  it("saves a refresh only over the sign-in it spent", async () => {
    await saveLogin(SERVER, expired(), { select: true });
    const replaced: OAuthLogin = { ...expired(), access_token: "new", refresh_token: "rn", expires_at: Date.now() + 3_600_000 };
    // As a writer that took the lock over while this refresh slept past its
    // staleness would: the store changes under the exchange.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        writeFileSync(join(dir, "langalpha", "credentials.json"), JSON.stringify({ current: SERVER, servers: { [SERVER]: replaced } }));
        return Response.json({ access_token: "a1", refresh_token: "r1", expires_in: 3600 });
      }),
    );
    expect(await resolveCredential({ env: {} }).token()).toBe("new");
    expect(readStore().servers[SERVER]).toEqual(replaced);
  });
});

describe("the store's lock", () => {
  it("lets one process take over a stale lock when several race for it", async () => {
    // Real processes, since the race is between them: each waits on the
    // same stale lock, then logs entering and leaving while it holds it.
    const lock = join(dir, "langalpha", "credentials.lock");
    mkdirSync(lock, { recursive: true });
    writeFileSync(join(lock, `${Date.now() - 60_000}.99999.dead`), "");
    const script = join(dir, "racer.mjs");
    await build({
      stdin: {
        contents: `
          import { appendFileSync } from "node:fs";
          import { withStoreLock } from ${JSON.stringify(resolve("src/store.ts"))};
          const log = process.argv[2];
          const start = Number(process.argv[3]);
          while (Date.now() < start) {}
          for (let i = 0; i < 5; i++) {
            await withStoreLock(async () => {
              appendFileSync(log, \`in \${process.pid}\\n\`);
              await new Promise((r) => setTimeout(r, 2));
              appendFileSync(log, \`out \${process.pid}\\n\`);
            });
          }
        `,
        resolveDir: resolve("."),
        loader: "ts",
      },
      bundle: true,
      platform: "node",
      format: "esm",
      outfile: script,
      logLevel: "silent",
    });
    const log = join(dir, "log");
    writeFileSync(log, "");
    const start = Date.now() + 500;
    const env = { ...process.env, XDG_CONFIG_HOME: dir };
    const racers = Array.from({ length: 8 }, () => {
      const child = spawn(process.execPath, [script, log, String(start)], { env, stdio: "inherit" });
      return new Promise<number | null>((done) => child.on("exit", done));
    });
    expect(await Promise.all(racers)).toEqual(Array(8).fill(0));
    const lines = readFileSync(log, "utf8").trim().split("\n");
    expect(lines).toHaveLength(8 * 5 * 2);
    for (let i = 0; i < lines.length; i += 2) {
      expect(lines[i]).toMatch(/^in /);
      expect(lines[i + 1]).toBe(lines[i]!.replace("in", "out"));
    }
    expect(existsSync(lock)).toBe(false);
  }, 20_000);
});
