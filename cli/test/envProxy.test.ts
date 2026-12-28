import { spawn } from "node:child_process";
import http from "node:http";
import net from "node:net";
import type { AddressInfo } from "node:net";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { build } from "esbuild";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

// A child `node` with Node's environment-proxy mode on, an HTTP_PROXY naming a
// listener that stands in for a remote proxy, and a loopback server that
// answers: the token must reach the server or be refused, never the proxy.

let dir: string;
let script: string;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), "la-envproxy-"));
  const entry = join(dir, "entry.ts");
  const src = join(process.cwd(), "src");
  writeFileSync(
    entry,
    `import { Api } from ${JSON.stringify(join(src, "http.ts"))};
import { resolveCredential } from ${JSON.stringify(join(src, "credentials.ts"))};
import { deviceLogin } from ${JSON.stringify(join(src, "login.ts"))};
const [base, how] = process.argv.slice(2);
const api = new Api(resolveCredential({ server: base, token: "secret-token", env: {} }));
try {
  // Bytes go by node:http, everything else by fetch.
  await (how === "device" ? deviceLogin({ issuer: base, clientId: "cli" }, () => {}) : how === "raw" ? api.json("PUT", "/x", { body: new Uint8Array([1, 2, 3]) }) : api.json("GET", "/x"));
  console.log("sent");
} catch (e) {
  console.log("refused: " + (e as Error).message);
}
`,
  );
  script = join(dir, "entry.mjs");
  await build({ entryPoints: [entry], outfile: script, bundle: true, platform: "node", format: "esm", define: { __LA_VERSION__: '"test"' }, logLevel: "silent" });
});

afterAll(() => rmSync(dir, { recursive: true, force: true }));

interface How {
  /** Send bytes, which go by node:http rather than fetch. */
  raw?: boolean;
  /** Sign in from another device, with this server as the issuer and its
   *  device endpoint under another name for the same host. */
  device?: boolean;
  /** Serve on ::1 and send to [::1]. */
  ipv6?: boolean;
}

async function run(
  noProxy: string | undefined | ((port: number) => string),
  lowerNoProxy?: string,
  mode: NodeJS.ProcessEnv = { NODE_USE_ENV_PROXY: "1" },
  how: How = {},
): Promise<{ out: string; proxyConnections: number; serverHits: string[] }> {
  let proxyConnections = 0;
  const proxy = net.createServer((s) => {
    proxyConnections++;
    s.destroy();
  });
  const serverHits: string[] = [];
  const server = http.createServer((req, res) => {
    serverHits.push(String(req.headers.authorization));
    const at = `http://${req.headers.host}`;
    const settings = {
      issuer: at,
      authorization_endpoint: `${at}/a`,
      token_endpoint: `${at}/t`,
      device_authorization_endpoint: `${at.replace("127.0.0.1", "localhost")}/d`,
    };
    res.writeHead(200, { "content-type": "application/json" }).end(how.device ? JSON.stringify(settings) : "{}");
  });
  await Promise.all([
    new Promise<void>((r) => proxy.listen(0, "127.0.0.1", r)),
    new Promise<void>((r) => server.listen(0, how.ipv6 ? "::1" : "127.0.0.1", r)),
  ]);
  const port = (server.address() as AddressInfo).port;
  if (typeof noProxy === "function") noProxy = noProxy(port);
  const env: NodeJS.ProcessEnv = {
    PATH: process.env.PATH,
    ...mode,
    HTTP_PROXY: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
  };
  if (noProxy !== undefined) env.NO_PROXY = noProxy;
  if (lowerNoProxy !== undefined) env.no_proxy = lowerNoProxy;
  const base = how.ipv6 ? `http://[::1]:${port}` : `http://127.0.0.1:${port}`;
  const out = await new Promise<string>((resolve) => {
    const child = spawn(process.execPath, [script, base, how.device ? "device" : how.raw ? "raw" : "fetch"], { env });
    let text = "";
    child.stdout.on("data", (c) => (text += c));
    child.on("close", () => resolve(text.trim()));
  });
  proxy.close();
  server.close();
  return { out, proxyConnections, serverHits };
}

/** Whether a child `node` with NODE_USE_ENV_PROXY=1 sends a fetch to the
 *  HTTP_PROXY it names rather than to the host. Both are loopback listeners
 *  that hang up at once, so the fetch ends either way. */
async function fetchUsesEnvProxy(): Promise<boolean> {
  const reached: string[] = [];
  const listener = (name: string) =>
    net.createServer((s) => {
      reached.push(name);
      s.destroy();
    });
  const proxy = listener("proxy");
  const host = listener("host");
  await Promise.all([proxy, host].map((l) => new Promise<void>((r) => l.listen(0, "127.0.0.1", r))));
  const port = (l: net.Server) => (l.address() as AddressInfo).port;
  const env = { PATH: process.env.PATH, NODE_USE_ENV_PROXY: "1", HTTP_PROXY: `http://127.0.0.1:${port(proxy)}` };
  const fetching = `fetch("http://127.0.0.1:${port(host)}/").catch(() => {})`;
  await new Promise<void>((resolve) => {
    const child = spawn(process.execPath, ["-e", fetching], { env, stdio: "ignore" });
    child.on("close", () => resolve());
  });
  proxy.close();
  host.close();
  return reached.includes("proxy");
}

// The mode exists from Node 22.21 and 24.0, where NODE_USE_ENV_PROXY reaches
// fetch; the --use-env-proxy flag came later on the 24 line, so a Node is
// asked rather than its flags read. An older Node proxies nothing.
const flag = process.allowedNodeEnvironmentFlags.has("--use-env-proxy");
const proxies = flag || (await fetchUsesEnvProxy());

describe.runIf(!proxies)("a token sent over plain http on a Node without the mode", () => {
  it("goes straight to the server", async () => {
    const r = await run(undefined);
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });
});

describe.runIf(proxies)("a token sent over plain http to this machine", () => {
  it("is refused, not handed to an environment proxy, when no_proxy leaves the host out", async () => {
    const r = await run(undefined);
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual([]);
    expect(r.out).toMatch(/^refused: .*NO_PROXY/);
  });

  it("starts no sign-in from another device through an environment proxy", async () => {
    const r = await run("127.0.0.1", undefined, undefined, { device: true });
    expect(r.proxyConnections).toBe(0);
    expect(r.out).toMatch(/^refused: .*Add localhost to NO_PROXY/);
  });

  it("goes straight to the server when NO_PROXY names the host", async () => {
    const r = await run("localhost,127.0.0.1");
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });

  it("goes straight to the server when NO_PROXY names the host after a comma and a space", async () => {
    const r = await run("localhost, 127.0.0.1");
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });

  it("goes straight to the server when NO_PROXY is the wildcard alone", async () => {
    const r = await run("*");
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });

  // Node releases disagree on these forms, so none of them names the host.
  it.each(["localhost,*", "0.0.1", "*0.0.1", "127.0.0.1:1", "localhost 127.0.0.1"])("is refused when NO_PROXY is %s", async (noProxy) => {
    const r = await run(noProxy);
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual([]);
    expect(r.out).toMatch(/^refused: .*NO_PROXY/);
  });

  it("goes straight to the server when NO_PROXY names a suffix of the host", async () => {
    const r = await run(".0.0.1");
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });

  // A Node without the flag refuses to start with it in NODE_OPTIONS, and
  // reads NODE_USE_ENV_PROXY by rules of its own.
  describe.runIf(flag)("on a Node with the --use-env-proxy flag", () => {
    it.each(["--use-env-proxy", "--use-env-proxy=true", "--use_env_proxy"])("is refused when NODE_OPTIONS is %s", async (option) => {
      const r = await run(undefined, undefined, { NODE_OPTIONS: option });
      expect(r.proxyConnections).toBe(0);
      expect(r.serverHits).toEqual([]);
      expect(r.out).toMatch(/^refused: .*NO_PROXY/);
    });

    it.each([{ NODE_USE_ENV_PROXY: "1", NODE_OPTIONS: "--no-use-env-proxy" }, { NODE_USE_ENV_PROXY: "true" }])(
      "goes straight to the server when the mode is off (%o)",
      async (mode) => {
        const r = await run(undefined, undefined, mode);
        expect(r.out).toBe("sent");
        expect(r.proxyConnections).toBe(0);
        expect(r.serverHits).toEqual(["Bearer secret-token"]);
      },
    );
  });

  it("goes straight to the server when the mode is off ({})", async () => {
    const r = await run(undefined, undefined, {});
    expect(r.out).toBe("sent");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual(["Bearer secret-token"]);
  });

  // node:http keeps a port as text and takes none on a suffix, and matches an
  // IPv6 address without its brackets where fetch wants them: a form only
  // one transport passes by is no name for the host.
  const oneTransportOnly: [string, (port: number) => string, How][] = [
    ["a suffix with the port", (port) => `.0.0.1:${port}`, {}],
    ["a wildcard suffix with the port", (port) => `*.0.0.1:${port}`, {}],
    ["the port with a leading zero", (port) => `127.0.0.1:0${port}`, {}],
    ["an IPv6 address in brackets alone", () => "[::1]", { ipv6: true }],
    ["an IPv6 address without brackets alone", () => "::1", { ipv6: true }],
  ];
  describe.each([{ raw: false }, { raw: true }])("sending %o", ({ raw }) => {
    it.each(oneTransportOnly)("is refused when NO_PROXY is %s", async (_, noProxy, how) => {
      const r = await run(noProxy, undefined, undefined, { ...how, raw });
      expect(r.proxyConnections).toBe(0);
      expect(r.serverHits).toEqual([]);
      expect(r.out).toMatch(/^refused: .*NO_PROXY/);
    });

    it.each<[string, (port: number) => string, How]>([
      ["the host with its port", (port) => `127.0.0.1:${port}`, {}],
      ["an IPv6 address in both forms", () => "::1,[::1]", { ipv6: true }],
    ])("goes straight to the server when NO_PROXY is %s", async (_, noProxy, how) => {
      const r = await run(noProxy, undefined, undefined, { ...how, raw });
      expect(r.out).toBe("sent");
      expect(r.proxyConnections).toBe(0);
      expect(r.serverHits).toEqual(["Bearer secret-token"]);
    });
  });

  it("reads no_proxy before NO_PROXY, as Node does", async () => {
    const r = await run("127.0.0.1", "elsewhere.example");
    expect(r.proxyConnections).toBe(0);
    expect(r.serverHits).toEqual([]);
    expect(r.out).toMatch(/^refused: .*NO_PROXY/);
  });
});
