import { Readable } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { APPS, apps, MAX_STDIN_BYTES } from "../src/commands/apps.js";
import { select, type Ctx } from "../src/commands/command.js";
import { COMMANDS } from "../src/commands/index.js";
import { CliError, Exit, unreachable } from "../src/errors.js";
import { help } from "../src/help.js";
import { Api } from "../src/http.js";

const run = apps.find((c) => c.words[0] === "slack");

function api(answer: unknown) {
  const json = vi.fn(async (..._args: unknown[]) => new Response(typeof answer === "string" ? answer : JSON.stringify(answer)));
  return { api: { send: json } as unknown as Api, json };
}

/** An api whose send fails with ``e``. */
function failing(e: unknown) {
  const send = vi.fn(async (..._args: unknown[]) => Promise.reject(e));
  return { send } as unknown as Api;
}

/** A fetch failure as Node gives it, its cause the connection's error. */
function fetchFailed(cause: Error) {
  return unreachable("http://localhost:8000", new TypeError("fetch failed", { cause }));
}

const coded = (message: string, code: string) => Object.assign(new Error(message), { code });

const UNKNOWN = "Whether the command took effect is unknown. Do not run it again; tell the user it couldn't be confirmed.";

async function failure(a: Api): Promise<CliError> {
  const e = await run!.run(ctx(a, ["channel", "open", "--title", "Q3"])).catch((x: unknown) => x);
  expect(e).toBeInstanceOf(CliError);
  return e as CliError;
}

function ctx(a: Api, argv: string[]): Ctx {
  return { api: a, args: new Args(new Map(), new Map()), json: false, argv };
}

function capture() {
  const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
  return {
    out: () => out.mock.calls.map(([t]) => String(t)).join(""),
    err: () => err.mock.calls.map(([t]) => String(t)).join(""),
  };
}

function stdinOf(text: string) {
  const read = vi.fn(() => Readable.from([Buffer.from(text)]));
  vi.spyOn(process, "stdin", "get").mockImplementation(read as unknown as () => typeof process.stdin);
  return read;
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("la <app>", () => {
  it("is one command per app", () => {
    expect(apps.map((c) => c.words)).toEqual(APPS.map((app) => [app]));
  });

  it("passes every word after it through unread, global options before it kept", () => {
    const argv = ["--server", "http://localhost:8000", "slack", "channel", "open", "--title", "Q3 review", "--json", "-x"];
    const s = select(COMMANDS, argv);
    expect(s.command?.words).toEqual(["slack"]);
    expect(s.passed).toEqual(["channel", "open", "--title", "Q3 review", "--json", "-x"]);
    expect(s.rest).toEqual(["--server", "http://localhost:8000"]);
    expect(select(COMMANDS, ["slack"]).passed).toEqual([]);
    expect(select(COMMANDS, ["feishu", "doc", "create", "-", "--title", "Q3"]).passed).toEqual(["doc", "create", "-", "--title", "Q3"]);
  });

  it("is left out of the command list, and of an unknown command's help", () => {
    expect(help()).not.toMatch(/\bslack\b/);
    expect(help()).not.toMatch(/\bfeishu\b/);
    expect(help()).toContain("threads list");
  });

  it("sends its words and prints the answer verbatim, exiting with its code", async () => {
    const io = capture();
    const { api: a, json } = api({ exit_code: 3, stdout: "Opened #q3-review\n", stderr: "note: slow\n" });

    const code = await run!.run(ctx(a, ["channel", "open", "--title", "Q3 review"]));

    expect(json).toHaveBeenCalledWith("POST", "/api/v1/apps/slack/cli", {
      body: { argv: ["channel", "open", "--title", "Q3 review"], stdin: null },
    });
    expect(code).toBe(3);
    expect(io.out()).toBe("Opened #q3-review\n");
    expect(io.err()).toBe("note: slow\n");
  });

  it("sends each app's words to that app", async () => {
    capture();
    const { api: a, json } = api({ exit_code: 0, stdout: "", stderr: "" });

    await apps.find((c) => c.words[0] === "feishu")!.run(ctx(a, ["chat", "history", "--limit", "20"]));

    expect(json).toHaveBeenCalledWith("POST", "/api/v1/apps/feishu/cli", {
      body: { argv: ["chat", "history", "--limit", "20"], stdin: null },
    });
  });

  it("reads stdin only for a lone -", async () => {
    capture();
    const read = stdinOf("# Report\n");
    const { api: a, json } = api({ exit_code: 0, stdout: "", stderr: "" });

    await run!.run(ctx(a, ["channel", "publish", "--name", "-x", "report.md"]));
    expect(read).not.toHaveBeenCalled();
    expect(json.mock.calls[0]![2]).toEqual({ body: { argv: ["channel", "publish", "--name", "-x", "report.md"], stdin: null } });

    await run!.run(ctx(a, ["channel", "publish", "-", "--name", "Report"]));
    expect(read).toHaveBeenCalled();
    expect(json.mock.calls[1]![2]).toEqual({ body: { argv: ["channel", "publish", "-", "--name", "Report"], stdin: "# Report\n" } });
  });

  it("refuses stdin past 64 KB rather than send part of it", async () => {
    stdinOf("x".repeat(MAX_STDIN_BYTES + 1));
    const { api: a, json } = api({ exit_code: 0, stdout: "", stderr: "" });

    const refused = await run!.run(ctx(a, ["channel", "publish", "-"])).catch((e: unknown) => e);

    expect(refused).toBeInstanceOf(CliError);
    expect((refused as CliError).code).toBe(Exit.usage);
    expect(json).not.toHaveBeenCalled();
  });

  it("keeps escape sequences in the answer off the terminal", async () => {
    const io = capture();
    const { api: a } = api({ exit_code: 0, stdout: "a\u001b]0;title\u0007b\n", stderr: "" });

    await run!.run(ctx(a, ["channel", "comments"]));

    expect(io.out()).toBe("a]0;titleb\n");
  });

  it("fails on an answer that is not a command's output", async () => {
    const { api: a } = api({ exit_code: "0", stdout: "", stderr: "" });

    const refused = await run!.run(ctx(a, ["channel", "comments"])).catch((e: unknown) => e);

    expect(refused).toBeInstanceOf(CliError);
    expect((refused as CliError).code).toBe(Exit.error);
  });

  it("says an answer that could not be read leaves the outcome unknown", async () => {
    for (const answer of ["not json", ""]) {
      const err = await failure(api(answer).api);
      expect(err.code).toBe(Exit.error);
      expect(err.message).toContain(UNKNOWN);
    }
  });
});

describe("la <app> when the request fails", () => {
  it.each([
    ["the connection closed after sending", coded("other side closed", "UND_ERR_SOCKET")],
    ["a reset", coded("read ECONNRESET", "ECONNRESET")],
    ["no answer in time", coded("Headers Timeout Error", "UND_ERR_HEADERS_TIMEOUT")],
    ["a failure naming no code", new Error("terminated")],
    ["a TLS alert, which may follow the request", coded("tlsv13 alert certificate required", "ERR_SSL_TLSV13_ALERT_CERTIFICATE_REQUIRED")],
    ["a handshake alert", coded("sslv3 alert handshake failure", "ERR_SSL_SSLV3_ALERT_HANDSHAKE_FAILURE")],
    ["a renegotiation refused", coded("TLS session renegotiation disabled for this socket", "ERR_TLS_RENEGOTIATION_DISABLED")],
  ])("after it may have been sent (%s) says not to run it again", async (_, cause) => {
    const err = await failure(failing(fetchFailed(cause)));

    expect(err.code).toBe(Exit.error);
    expect(err.message).toBe(`The connection to the server failed (${cause.message}). ${UNKNOWN}`);
  });

  it.each([502, 504, 524, 500])("with a %i says not to run it again", async (status) => {
    const err = await failure(failing(new CliError("<html>bad gateway</html>", Exit.error, { status })));

    expect(err.code).toBe(Exit.error);
    expect(err.message).toBe(`The server failed (HTTP ${status}). ${UNKNOWN}`);
  });

  it("with an answer cut short says not to run it again", async () => {
    const send = vi.fn(async () => ({ text: () => Promise.reject(new TypeError("terminated")) }));

    const err = await failure({ send } as unknown as Api);

    expect(err.message).toBe(`The server's answer was cut short (terminated). ${UNKNOWN}`);
  });

  it.each([
    ["refused", Object.assign(new AggregateError([coded("connect ECONNREFUSED ::1:8000", "ECONNREFUSED"), coded("connect ECONNREFUSED 127.0.0.1:8000", "ECONNREFUSED")], ""), { code: "ECONNREFUSED" })],
    ["no such host", coded("getaddrinfo ENOTFOUND x", "ENOTFOUND")],
    ["a certificate refused", coded("certificate has expired", "CERT_HAS_EXPIRED")],
    ["a certificate it cannot verify", coded("unable to verify the first certificate", "UNABLE_TO_VERIFY_LEAF_SIGNATURE")],
    ["a self-signed certificate", coded("self-signed certificate", "DEPTH_ZERO_SELF_SIGNED_CERT")],
    ["a certificate for another host", coded("Hostname/IP does not match certificate's altnames", "ERR_TLS_CERT_ALTNAME_INVALID")],
  ])("before sending (%s) stays a failure to reach the server", async (_, cause) => {
    const sent = fetchFailed(cause);

    const err = await failure(failing(sent));

    expect(err).toBe(sent);
    expect(err.message).toMatch(/^Cannot reach http:\/\/localhost:8000/);
    expect(err.message).not.toContain("unknown");
  });

  it.each([
    [403, "subagent", Exit.auth],
    [422, undefined, Exit.usage],
    [404, undefined, Exit.notFound],
    [503, "not_configured", Exit.error],
  ])("with a %i the server refused stays the refusal", async (status, reason, code) => {
    const refused = new CliError("Only the main agent runs `la slack`", code, { status, reason });

    const err = await failure(failing(refused));

    expect(err).toBe(refused);
  });

  it("reads the real client's failures the same way", async () => {
    const real = new Api({ baseUrl: "http://server.test", token: async () => "tok", renew: async () => false });
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);
    try {
      fetchMock.mockResolvedValueOnce(new Response("<html>gateway timeout</html>", { status: 504 }));
      expect((await failure(real)).message).toBe(`The server failed (HTTP 504). ${UNKNOWN}`);

      fetchMock.mockRejectedValueOnce(new TypeError("fetch failed", { cause: coded("other side closed", "UND_ERR_SOCKET") }));
      expect((await failure(real)).message).toBe(`The connection to the server failed (other side closed). ${UNKNOWN}`);

      fetchMock.mockRejectedValueOnce(new TypeError("fetch failed", { cause: coded("connect ECONNREFUSED", "ECONNREFUSED") }));
      expect((await failure(real)).message).toBe("Cannot reach http://server.test (connect ECONNREFUSED)");

      const notConfigured = { detail: { message: "Messaging is not set up on this server", type: "not_configured" } };
      fetchMock.mockResolvedValueOnce(new Response(JSON.stringify(notConfigured), { status: 503 }));
      expect((await failure(real)).message).toBe("Messaging is not set up on this server");
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
