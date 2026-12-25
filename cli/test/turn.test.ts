import { afterEach, describe, expect, it, vi } from "vitest";
import { Args } from "../src/args.js";
import type { Ctx } from "../src/commands/command.js";
import { billsTo } from "../src/commands/models.js";
import { threads } from "../src/commands/threads.js";
import { detailReason, Exit } from "../src/errors.js";
import type { Api } from "../src/http.js";
import { printable } from "../src/output.js";
import { answerText, describeInterrupt, turn } from "../src/turn.js";

/** An api whose every call answers with these SSE frames. */
function sseApi(...frames: [string, object][]): Api {
  const body = frames.map(([event, data]) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`).join("");
  return { send: vi.fn(async () => new Response(body)) } as unknown as Api;
}

function ctx(api: Api, flags: Record<string, string | true> = {}, operands: Record<string, string> = {}): Ctx {
  return { api, args: new Args(new Map(Object.entries(flags)), new Map(Object.entries(operands))), json: false };
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("turn", () => {
  it("fails on the server's retry frame, and says how to retry", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const api = sseApi(
      ["metadata", { thread_id: "t1", run_id: "r1" }],
      ["retry", { message: "Temporary error occurred", thread_id: "t1", recovery: "retry", run_id: "r1" }],
    );
    expect(await turn(ctx(api, { wait: true }), { method: "POST", path: "/x", thread: { id: "t1" } })).toBe(Exit.failed);
    const said = err.mock.calls.map(([text]) => String(text)).join("");
    expect(said).toContain("Turn failed: Temporary error occurred");
    expect(said).toContain("langalpha threads retry t1");
  });

  it("takes the run's own end as its verdict", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const ended = (outcome: string) =>
      sseApi(["metadata", { thread_id: "t1", run_id: "r1" }], ["message_chunk", { content: "par" }], ["run_end", { outcome }]);
    const wait = (api: Api) => turn(ctx(api, { wait: true }), { method: "POST", path: "/x", thread: { id: "t1" } });
    expect(await wait(ended("error"))).toBe(Exit.failed);
    expect(await wait(ended("cancelled"))).toBe(Exit.failed);
    expect(err.mock.calls.map(([text]) => String(text)).join("")).toContain("Turn cancelled.");
    expect(await wait(ended("completed"))).toBe(Exit.ok);
  });

  it("never reads a stream that closed before the turn ended as done", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const torn = sseApi(["metadata", { thread_id: "t1", run_id: "r1" }], ["message_chunk", { content: "par" }]);
    expect(await turn(ctx(torn, { wait: true }), { method: "POST", path: "/x" })).toBe(Exit.error);
    expect(err.mock.calls.map(([text]) => String(text)).join("")).toContain("threads follow t1");
    // Detached, the run once named is all that was asked for.
    expect(await turn(ctx(torn, { detach: true }), { method: "POST", path: "/x" })).toBe(Exit.ok);
  });

  it("names the thread in its hints by the handle the first frame announces", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const api = sseApi(
      ["metadata", { thread_id: "t1", run_id: "r1", handle: "nvda-margins-4821" }],
      ["interrupt", { thread_id: "t1", interrupt_id: "i1", action_requests: [{ type: "x", description: "Run it" }] }],
    );
    expect(await turn(ctx(api, { wait: true }), { method: "POST", path: "/x", thread: { id: "t1" } })).toBe(Exit.paused);
    const said = err.mock.calls.map(([text]) => String(text)).join("");
    expect(said).toContain("threads approve nvda-margins-4821");
    expect(said).toContain("thread nvda-margins-4821\n");
    expect(said).not.toContain("t1");
  });

  it("reads a new thread's handle once, waiting for its title call", async () => {
    vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const api = sseApi(["metadata", { thread_id: "t9", run_id: "r9" }]) as unknown as { json: unknown };
    api.json = vi.fn(async () => ({ thread_id: "t9", handle: "amd-revenue-6523" }));
    const a = api as unknown as Api;
    expect(await turn(ctx(a, { detach: true }), { method: "POST", path: "/x" })).toBe(Exit.ok);
    expect(a.json).toHaveBeenCalledWith("GET", "/api/v1/threads/by-handle/t9", { query: { wait: 5 } });
    expect(out.mock.calls.map(([text]) => String(text)).join("")).toContain("Started turn r9 on thread amd-revenue-6523.");
  });

  it("strips terminal escapes from what the server says", async () => {
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const api = sseApi(
      ["message_chunk", { content: "hi\u001b]0;pwned\u0007 there\n" }],
      ["error", { message: "bad\u001b[2J", recovery: "resend" }],
    );
    expect(await turn(ctx(api), { method: "POST", path: "/x" })).toBe(Exit.failed);
    const all = [...out.mock.calls, ...err.mock.calls].map(([text]) => String(text)).join("");
    expect(all).not.toContain("\u001b");
    expect(all).toContain("hi]0;pwned there");
    expect(all).toContain("send the message again");
  });
});

/** Runs a turn over ``frames`` and returns what it wrote to stdout. */
async function stdoutOf(flags: Record<string, string | true>, frames: [string, object][], json = false): Promise<string> {
  vi.spyOn(process.stderr, "write").mockImplementation(() => true);
  const out = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
  out.mockClear();
  const c = { ...ctx(sseApi(...frames), flags), json };
  expect(await turn(c, { method: "POST", path: "/x", thread: { id: "t1" } })).toBe(Exit.ok);
  return out.mock.calls.map(([text]) => String(text)).join("");
}

const call = (id: string, args: object, agent = "model") =>
  ["tool_calls", { agent, tool_calls: [{ name: "send_message", args, id, type: "tool_call" }] }] as [string, object];
const result = (id: string, posted: boolean, agent = "tools") =>
  ["tool_call_result", { agent, tool_call_id: id, content: "ok", ...(posted ? { artifact: { type: "conversation_message" } } : {}) }] as [
    string,
    object,
  ];
const prose = (content: string) => ["message_chunk", { agent: "model", content, content_type: "text" }] as [string, object];

describe("a bot's reply", () => {
  // Two posts, confirmed out of call order, among sends that are not posts:
  // one to a chat app, one refused, one from a subagent's lane.
  const bot: [string, object][] = [
    ["metadata", { thread_id: "t1", run_id: "r1" }],
    prose("Let me check."),
    call("c1", { text: "First post." }),
    call("c2", { text: "Second post.", target: "" }),
    call("c3", { text: "To Slack.", target: "slack:C1" }),
    call("c4", { text: "Refused." }),
    call("c5", { text: "A subagent's." }, "task:abc"),
    result("c2", true),
    result("c1", true),
    result("c3", true),
    result("c4", false),
    result("c5", true, "task:abc"),
    prose("Posted both."),
    ["run_end", { outcome: "completed" }],
  ];

  it("is its confirmed posts in call order, waited for", async () => {
    expect(await stdoutOf({ wait: true }, bot)).toBe("First post.\n\nSecond post.\n");
  });

  it("streams each post once confirmed, and no prose after the first", async () => {
    expect(await stdoutOf({}, bot)).toBe("Let me check.\n\nFirst post.\n\nSecond post.\n");
  });

  it("leaves an ordinary thread's answer as its prose, byte for byte", async () => {
    // A send with no target outside a bot's conversation goes to the chat app
    // the turn came from: its result carries no post artifact.
    const ordinary: [string, object][] = [
      ["metadata", { thread_id: "t1", run_id: "r1" }],
      prose("Hello"),
      ["message_chunk", { agent: "model", content: "thinking", content_type: "reasoning" }],
      call("c1", { text: "Sent." }),
      result("c1", false),
      prose(" there"),
      ["run_end", { outcome: "completed" }],
    ];
    expect(await stdoutOf({}, ordinary)).toBe("Hello there\n");
    expect(await stdoutOf({ wait: true }, ordinary)).toBe("Hello there\n");
    expect(await stdoutOf({ wait: true }, ordinary, true)).toBe(
      `${JSON.stringify({ thread_id: "t1", status: "completed", text: "Hello there", run_id: "r1" })}\n`,
    );
  });
});

describe("a reply that stopped short", () => {
  const finish = (finish_reason: string) => ["message_chunk", { agent: "model", content_type: "text", finish_reason }] as [string, object];
  const frames = (...ends: [string, object][]): [string, object][] => [
    ["metadata", { thread_id: "t1", run_id: "r1" }],
    prose("Revenue was $1"),
    ...ends,
    ["run_end", { outcome: "completed" }],
  ];

  it("says so, in the JSON too", async () => {
    const said = JSON.parse(await stdoutOf({ wait: true }, frames(finish("length")), true)) as object;
    expect(said).toMatchObject({ status: "completed", text: "Revenue was $1", reply_end: "length" });
    vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const err = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    await turn(ctx(sseApi(...frames(finish("refusal"))), { wait: true }), { method: "POST", path: "/x" });
    expect(err.mock.calls.map(([text]) => String(text)).join("")).toContain("The model declined to finish its reply.");
  });

  it("says nothing once the model went on and finished", async () => {
    const cut = ["tool_calls", { agent: "model", tool_calls: [], early_end: "length" }] as [string, object];
    const went = await stdoutOf({ wait: true }, frames(cut, finish("tool_calls"), finish("stop")), true);
    expect(JSON.parse(went)).not.toHaveProperty("reply_end");
    // A run that ends on the refused call itself was still cut off.
    expect(JSON.parse(await stdoutOf({ wait: true }, frames(cut, finish("tool_calls")), true))).toHaveProperty("reply_end", "length");
  });
});

describe("answering an order", () => {
  it("refuses locally, since an answer of the usual shape would turn it down", async () => {
    const order = { name: "place_order", description: "Buy 10 AAPL", attempt_id: "a1", order: {} };
    const api = sseApi(["interrupt", { interrupt_id: "i1", kind: "order_approval", action_requests: [order] }]);
    for (const verdict of ["approve", "reject"]) {
      const answer = threads.find((c) => c.words[1] === verdict)!;
      await expect(answer.run(ctx(api, {}, { id: "t1" }))).rejects.toThrow(/only the LangAlpha app/);
    }
    // Only the replay was read; nothing was answered.
    expect(vi.mocked(api.send).mock.calls.every(([method]) => method === "GET")).toBe(true);
  });

  it("points at the app", () => {
    const text = describeInterrupt("t1", {
      interrupt_id: "i",
      kind: "order_approval",
      action_requests: [{ name: "place_order", description: "Buy 10 AAPL" }],
    });
    expect(text).toContain("Buy 10 AAPL");
    expect(text).toContain("in the LangAlpha app");
    expect(text).not.toContain("threads approve");
  });
});

describe("server text", () => {
  it("reads a structured refusal's type, else its code", () => {
    expect(detailReason({ detail: { message: "m", type: "order_decision_forbidden" } })).toBe("order_decision_forbidden");
    expect(detailReason({ detail: { message: "m", code: "auth_failed" } })).toBe("auth_failed");
    expect(detailReason({ detail: "plain" })).toBeUndefined();
  });

  it("keeps newlines and tabs and drops other controls", () => {
    expect(printable("a\tb\nc\r\u001b[31md\u009b\u202e")).toBe("a\tb\nc[31md");
  });
});

describe("answerText", () => {
  it("keeps the reply and drops reasoning, which shares the event", () => {
    const chunk = (content_type: string | undefined, content = "x") => ({
      event: "message_chunk",
      data: content_type === undefined ? { content } : { content, content_type },
    });
    expect(answerText(chunk("text", "hi"))).toBe("hi");
    expect(answerText(chunk(undefined, "hi"))).toBe("hi");
    expect(answerText(chunk("reasoning"))).toBe("");
    expect(answerText(chunk("reasoning_signal", "start"))).toBe("");
    expect(answerText({ event: "tool_calls", data: { content: "x" } })).toBe("");
  });
});

describe("describeInterrupt", () => {
  it("shows a question with its options", () => {
    const text = describeInterrupt("t1", {
      interrupt_id: "i",
      action_requests: [{ type: "ask_user_question", question: "Which color?", options: ["red", "blue"] }],
    });
    expect(text).toContain("The agent asks: Which color?");
    expect(text).toContain("options: red | blue");
    expect(text).toContain('langalpha threads approve t1 --message "<answer>"');
  });

  it("lists what a tool approval would do", () => {
    const text = describeInterrupt("t1", {
      interrupt_id: "i",
      action_requests: [{ name: "Bash", args: {}, description: "Run rm -rf build" }],
    });
    expect(text).toContain("  Run rm -rf build\n");
  });
});

describe("billsTo", () => {
  const row = (fields: object) => ({ name: "m", provider: "p", custom: false, payer: null, ...fields }) as Parameters<typeof billsTo>[0];
  it("names who a turn is billed to", () => {
    expect(billsTo(row({ payer: "credits" }))).toBe("LangAlpha credits");
    expect(billsTo(row({ payer: "own_key" }))).toBe("your API key");
    expect(billsTo(row({ payer: "subscription", plan: "Claude", signed_in: true }))).toBe("your Claude subscription");
    expect(billsTo(row({ payer: "subscription", plan: "GLM Coding Plan", signed_in: true }))).toBe("your GLM Coding Plan");
    expect(billsTo(row({ payer: "subscription", plan: "ChatGPT", signed_in: false }))).toBe(
      "your ChatGPT subscription (not signed in)",
    );
  });
  it("says what a model nothing pays for needs", () => {
    expect(billsTo(row({ needs: "plan" }))).toBe("not on your plan");
    expect(billsTo(row({ needs: "key" }))).toBe("needs your API key");
  });
});
