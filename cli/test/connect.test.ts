import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import { Exit, type CliError } from "../src/errors.js";
import { Api } from "../src/http.js";

const { platform, getuid } = Object.getOwnPropertyDescriptors(process);
const real = { platform: platform!, ...(getuid && { getuid }) };

vi.mock("node:child_process", async (real) => ({
  ...(await real<typeof import("node:child_process")>()),
  spawnSync: () => ({ status: 0 }),
}));
const ask = vi.hoisted(() => vi.fn<(warning: string) => Promise<void>>());
vi.mock("../src/commands/command.js", async (real) => ({
  ...(await real<typeof import("../src/commands/command.js")>()),
  confirm: async () => {},
  ask,
}));
const { connect } = await import("../src/commands/connect.js");

/** Runs the command against a server that answers the pairing's installer with ``script``. */
async function run(script: string, { baseUrl = "https://app.test", json = false, yes = true } = {}) {
  const asked: { url: string; authorization: string | null }[] = [];
  vi.stubGlobal("fetch", async (url: URL, init: RequestInit = {}) => {
    asked.push({ url: String(url), authorization: new Headers(init.headers).get("authorization") });
    return new Response(script);
  });
  const out = vi.spyOn(process.stdout, "write").mockReturnValue(true);
  const err = vi.spyOn(process.stderr, "write").mockReturnValue(true);
  // Someone is signed in here, whose account this is not about.
  const api = new Api({ baseUrl, token: async () => "saved", renew: async () => false });
  const args = new Args<"yes", never>(new Map(yes ? [["yes", true]] : []), new Map());
  const failed = await connect.run({ api, args, json }).then(() => undefined, (e: CliError) => e);
  const text = (m: { mock: { calls: unknown[][] } }) => m.mock.calls.map(([t]) => String(t)).join("");
  return { failed, asked, out: text(out), err: text(err) };
}

beforeEach(() => {
  vi.stubEnv("LANGALPHA_CODE", "c0de");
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
});

describe("connect", () => {
  it("runs the installer of the code's pairing, with no part for whoever is signed in", async () => {
    const { failed, asked, out, err } = await run('test "$LANGALPHA_INSTALLER_CALLER" = cli && echo "Connected. Return to the app."');
    expect(failed).toBeUndefined();
    expect(asked).toEqual([{ url: "https://app.test/api/v1/computers/ssh/pairings/c0de/linux-helper", authorization: null }]);
    expect(err).toBe("Connected. Return to the app.\n");
    expect(out).toBe("");
    vi.restoreAllMocks();
    expect(JSON.parse((await run("true", { json: true })).out)).toEqual({ paired: true });
  });

  it("asks for the app's command where it came without its code", async () => {
    vi.stubEnv("LANGALPHA_CODE", "");
    const { failed, asked } = await run("exit 9");
    expect(failed).toMatchObject({ code: Exit.usage, message: expect.stringContaining("LANGALPHA_CODE=") });
    expect(asked).toEqual([]);
  });

  it("goes nowhere near a server the code may not reach in the clear", async () => {
    const { failed, asked } = await run("exit 9", { baseUrl: "http://app.example.com" });
    expect(failed).toMatchObject({ code: Exit.auth, message: expect.stringContaining("plain http") });
    expect(asked).toEqual([]);
  });

  it("replaces a live connection only when someone is there to say so", async () => {
    vi.stubEnv("LANGALPHA_PAIR_AGAIN", "yes");
    const { failed } = await run('test "$LANGALPHA_PAIR_AGAIN" = yes || exit 3');
    expect(failed).toMatchObject({ code: Exit.conflict, message: expect.stringContaining("already connected") });
    expect(failed?.message).not.toContain("account");
  });

  it("says so where the connection is another account's", async () => {
    const { failed } = await run('test "$LANGALPHA_PAIR_AGAIN" = yes || exit 4');
    expect(failed).toMatchObject({ code: Exit.conflict, message: expect.stringMatching(/another .+ account/) });
  });

  it("replaces it once the person agrees, and leaves it when they do not", async () => {
    const script = 'echo "again=$LANGALPHA_PAIR_AGAIN"; test "$LANGALPHA_PAIR_AGAIN" = yes || exit 4';
    ask.mockResolvedValueOnce();
    const agreed = await run(script, { yes: false });
    expect(ask).toHaveBeenCalledExactlyOnceWith(expect.stringContaining("takes that account's computer offline"));
    expect(agreed).toMatchObject({ failed: undefined, err: "again=\nagain=yes\n" });
    vi.restoreAllMocks();
    ask.mockRejectedValueOnce(new Error("Cancelled"));
    const declined = await run(script, { yes: false });
    expect(declined).toMatchObject({ failed: { message: "Cancelled" }, err: "again=\n" });
  });

  it("says why the installer stopped", async () => {
    const { failed } = await run('echo "Created symlink x" >&2; echo "This command has expired." >&2; exit 1');
    expect(failed).toMatchObject({ code: Exit.error, message: "This command has expired." });
  });
});
