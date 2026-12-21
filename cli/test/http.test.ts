import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Credential } from "../src/credentials.js";
import { CliError, Exit } from "../src/errors.js";
import { Api } from "../src/http.js";

const credential: Credential = {
  baseUrl: "http://server.test",
  token: async () => "tok",
  renew: async () => false,
};

const NOW = Date.parse("2026-11-14T12:00:00Z");
const later = (ms: number) => new Date(NOW + ms).toISOString();

const reply = (status: number, body: unknown, headers: Record<string, string> = {}) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...headers } });
const WAITING = "Waiting for the user to approve this in the LangAlpha app";
const APPROVED = "The user approved this in the LangAlpha app.\n";
const pending = (id: string, expires = later(30 * 60_000), headers: Record<string, string> = {}, message = WAITING) =>
  reply(403, { detail: { type: "approval_pending", approval_id: id, expires_at: expires, message } }, headers);

let time: number;
let sleeps: number[];
let stderr: string[];
let fetchMock: ReturnType<typeof vi.fn>;

function api(cred: Credential = credential): Api {
  return new Api(
    cred,
    {
      now: () => time,
      sleep: async (ms) => {
        sleeps.push(ms);
      },
    },
    (line) => void stderr.push(line),
  );
}

async function failure(p: Promise<unknown>): Promise<CliError> {
  try {
    await p;
  } catch (e) {
    return e as CliError;
  }
  throw new Error("expected a failure");
}

const approvalHeaders = () =>
  fetchMock.mock.calls.map(([, init]) => (init.headers as Record<string, string>)["x-langalpha-approval"]);

beforeEach(() => {
  time = NOW;
  sleeps = [];
  stderr = [];
  fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("approval wait", () => {
  it("sends the identical request again, naming the approval, and returns the success", async () => {
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(200, { ok: true }));
    const out = await api().json("DELETE", "/api/v1/threads/t1", { query: { force: true }, body: { x: 1 } });
    expect(out).toEqual({ ok: true });
    expect(fetchMock).toHaveBeenCalledTimes(3);
    for (const [url, init] of fetchMock.mock.calls) {
      expect(String(url)).toBe("http://server.test/api/v1/threads/t1?force=true");
      expect(init.method).toBe("DELETE");
      expect(init.body).toBe(JSON.stringify({ x: 1 }));
    }
    expect(approvalHeaders()).toEqual([undefined, "a1", "a1"]);
    const notices = stderr.filter((s) => s.startsWith("Waiting for"));
    expect(notices).toEqual([`${WAITING} (expires in 30 minutes)…\n`]);
  });

  it("says the user approved a request answered within the server's hold", async () => {
    fetchMock.mockResolvedValueOnce(reply(200, { ok: true }, { "x-langalpha-approved": "a1" }));
    expect(await api().json("POST", "/api/v1/knowledge/s1/entries")).toEqual({ ok: true });
    expect(stderr).toEqual([APPROVED]);
  });

  it("says the user approved after the wait line once a held request comes back a success", async () => {
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(200, { ok: true }, { "x-langalpha-approved": "a1" }));
    await api().json("POST", "/api/v1/knowledge/s1/entries");
    expect(stderr).toEqual([`${WAITING} (expires in 30 minutes)…\n`, APPROVED]);
  });

  it("says nothing of approval on a success nobody approved", async () => {
    fetchMock.mockResolvedValueOnce(reply(200, { ok: true }));
    await api().json("GET", "/api/v1/workspaces");
    expect(stderr).toEqual([]);
  });

  it("pauses between instant pending answers but not after a held one", async () => {
    fetchMock.mockImplementation(async () => {
      if (fetchMock.mock.calls.length === 1) return pending("a1");
      time += 50_000;
      return fetchMock.mock.calls.length === 2 ? pending("a1") : reply(200, {});
    });
    await api().send("DELETE", "/x");
    expect(sleeps).toEqual([1000]);
  });

  it("adopts the approval each pending answer names", async () => {
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(pending("a2"))
      .mockResolvedValueOnce(reply(200, {}));
    await api().send("DELETE", "/x");
    expect(approvalHeaders()).toEqual([undefined, "a1", "a2"]);
    expect(stderr.filter((s) => s.startsWith("Waiting"))).toHaveLength(1);
  });

  it("keeps waiting past the expiry the machine's clock reads; only the server ends it", async () => {
    fetchMock.mockImplementation(async () => {
      time += 40 * 60_000;
      return fetchMock.mock.calls.length < 3 ? pending("a1", later(-1000)) : reply(200, {});
    });
    await api().send("DELETE", "/x");
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it("prints the server's own waiting message", async () => {
    const message = "Waiting for the user to enter GITHUB_TOKEN in the LangAlpha app";
    fetchMock
      .mockResolvedValueOnce(pending("a1", later(30 * 60_000), {}, message))
      .mockResolvedValueOnce(reply(200, {}));
    await api().send("POST", "/x");
    expect(stderr).toEqual([`${message} (expires in 30 minutes)…\n`]);
  });

  it("measures the minutes left from the reply's own date", async () => {
    time = NOW + 2 * 60 * 60_000;
    const date = new Date(NOW).toUTCString();
    fetchMock.mockResolvedValueOnce(pending("a1", later(10 * 60_000), { date })).mockResolvedValueOnce(reply(200, {}));
    await api().send("DELETE", "/x");
    expect(stderr).toContain(`${WAITING} (expires in 10 minutes)…\n`);
  });

  it("stops with an error, nothing done, once the server says the request no longer waits", async () => {
    const message = "This request is no longer waiting in the app; nothing was done. Run the command again to ask again.";
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(403, { detail: { type: "approval_expired", message } }));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.message).toBe(message);
    expect(err.code).toBe(Exit.error);
    expect(err.reason).toBe("approval_expired");
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("turns a rejection into an auth error with the server's message", async () => {
    const message = "The user declined this in the app; nothing was done";
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(403, { detail: { type: "approval_rejected", message } }));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.message).toBe(message);
    expect(err.code).toBe(Exit.auth);
    expect(err.status).toBe(403);
    expect(err.reason).toBe("approval_rejected");
  });

  it("answers approval_limit as an error with the server's message", async () => {
    fetchMock.mockResolvedValueOnce(reply(429, { detail: { type: "approval_limit", message: "Too many waiting" } }));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.message).toBe("Too many waiting");
    expect(err.code).toBe(Exit.error);
    expect(err.reason).toBe("approval_limit");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("answers approval_unavailable as an error with the server's message, sending nothing again", async () => {
    const message = "Can't ask for approval right now; nothing was done. Try again shortly.";
    fetchMock.mockResolvedValueOnce(reply(503, { detail: { type: "approval_unavailable", message } }));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.message).toBe(message);
    expect(err.code).toBe(Exit.error);
    expect(err.reason).toBe("approval_unavailable");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("renews a token that lapses mid-wait and keeps waiting on the same approval", async () => {
    let token = "old";
    const renewing: Credential = {
      baseUrl: "http://server.test",
      token: async () => token,
      renew: async () => {
        token = "new";
        return true;
      },
    };
    fetchMock
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(401, { detail: "expired token" }))
      .mockResolvedValueOnce(pending("a1"))
      .mockResolvedValueOnce(reply(200, {}));
    await api(renewing).send("DELETE", "/x");
    expect(approvalHeaders()).toEqual([undefined, "a1", "a1", "a1"]);
    const auth = fetchMock.mock.calls.map(([, init]) => (init.headers as Record<string, string>).authorization);
    expect(auth).toEqual(["Bearer old", "Bearer old", "Bearer new", "Bearer new"]);
  });

  it("cancels a 401 without retrying when the credential can no longer be renewed", async () => {
    const expired = reply(401, { detail: "expired token" });
    fetchMock.mockResolvedValueOnce(expired);
    const error = new CliError("token file changed", Exit.auth);
    const client = api({ ...credential, renew: async () => { throw error; } });
    await expect(client.send("GET", "/x")).rejects.toBe(error);
    expect(expired.bodyUsed).toBe(true);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("lets an unreachable re-send propagate", async () => {
    fetchMock.mockResolvedValueOnce(pending("a1")).mockRejectedValueOnce(new TypeError("fetch failed"));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.reason).toBe("unreachable");
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("leaves an ordinary 403 as it was", async () => {
    fetchMock.mockResolvedValueOnce(reply(403, { detail: "Forbidden for this token" }));
    const err = await failure(api().send("DELETE", "/x"));
    expect(err.message).toBe("Forbidden for this token");
    expect(err.code).toBe(Exit.auth);
    expect(stderr).toEqual([]);
  });
});

describe("redirects", () => {
  const moved = (status: number, location: string) => new Response(null, { status, headers: { location } });
  const sentTo = () => fetchMock.mock.calls.map(([url]) => String(url));

  it("follows one within the server, with the token, and never one to another host", async () => {
    fetchMock.mockResolvedValueOnce(moved(307, "/y")).mockResolvedValueOnce(moved(302, "https://elsewhere.test/steal"));
    const err = await failure(api().send("GET", "/x"));
    expect(err.message).toBe(
      "The server at http://server.test redirected to https://elsewhere.test. If that is the right address, run the command again with it.",
    );
    expect(err.message).not.toContain("steal");
    expect(sentTo()).toEqual(["http://server.test/x", "http://server.test/y"]);
    expect(new Headers(fetchMock.mock.calls[1]![1].headers).get("authorization")).toBe("Bearer tok");
  });

  it("says a same-host http to https redirect wants https, and does not follow it", async () => {
    fetchMock.mockResolvedValueOnce(moved(301, "https://server.test/x?code=secret"));
    const err = await failure(api().send("GET", "/x"));
    expect(err.message).toBe("The server at http://server.test wants https. Run the command again with https://server.test.");
    expect(sentTo()).toEqual(["http://server.test/x"]);
  });

  it("asks again by GET, without the body, after a 303", async () => {
    fetchMock.mockResolvedValueOnce(moved(303, "/done")).mockResolvedValueOnce(reply(200, { ok: true }));
    expect(await api().json("POST", "/x", { body: { a: 1 } })).toEqual({ ok: true });
    const [, init] = fetchMock.mock.calls[1]!;
    expect(init.method).toBe("GET");
    expect(init.body).toBeUndefined();
    expect(new Headers(init.headers).get("content-type")).toBeNull();
  });

  it("refuses a path that would make the server's address another host's", async () => {
    const err = await failure(api().send("GET", "@elsewhere.test/x"));
    expect(err.message).toContain("Refusing");
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
