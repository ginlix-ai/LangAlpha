import type { Ctx } from "./commands/command.js";
import { CliError, Exit } from "./errors.js";
import { type Api, p, type RequestOptions } from "./http.js";
import { print, printable } from "./output.js";
import { frames, type SseFrame } from "./sse.js";
import { CLI_NAME, displayName } from "./name.js";

/** What an interrupt asks about, as the server's HITL middleware puts it. */
export interface ActionRequest {
  type?: string;
  name?: string;
  args?: unknown;
  description?: string;
  question?: string;
  options?: unknown;
}

export interface Interrupt {
  interrupt_id: string;
  /** ``order_approval`` for an order awaiting the user's verdict. */
  kind?: string;
  /** An answer carries one decision per request. */
  action_requests: ActionRequest[];
}

export interface TurnResult {
  thread_id?: string;
  /** The thread's handle, which the hints show it by. */
  handle?: string;
  run_id?: string;
  /** ``disconnected``: the stream closed before the turn said how it ended,
   *  which it does on every end it reaches, so the run may still be going. */
  status: "completed" | "interrupted" | "failed" | "cancelled" | "disconnected";
  text: string;
  /** How the last reply stopped short, if it did: cut off at the model's
   *  output limit, or declined by the model. */
  reply_end?: "length" | "refusal";
  interrupt?: Interrupt;
  error?: string;
  /** How a failed turn is tried again: ``retry`` when the server kept the
   *  failed run to retry, ``resend`` when nothing ran and the message must be
   *  sent again. */
  recovery?: string;
}

export interface TurnRequest {
  method: "GET" | "POST";
  path: string;
  body?: unknown;
  /** The thread, when the command names one: an answer or a failure the
   *  stream ends on before naming it still says which thread it was. */
  thread?: ThreadRef;
}

/** A thread: its id, and its handle when the command already has it. */
export interface ThreadRef {
  id: string;
  handle?: string;
}

/** How a thread is named in what the CLI prints: by its handle where it has one. */
export const shownAs = (ref: ThreadRef): string => ref.handle ?? ref.id;

/** How long, in seconds, a new thread's handle is waited for, as a hand-off
 *  waits; past it the thread gets a placeholder handle. */
const HANDLE_WAIT_S = 5;

/** Every command that runs or watches a turn comes through here. ``stream``
 *  (the default) prints the agent's words as they come, or each frame as a
 *  JSON line with ``--json``; ``--wait`` prints only the result; ``--detach``
 *  returns once the server names the run. */
export async function turn(ctx: Ctx, req: TurnRequest): Promise<number> {
  const { args, json } = ctx;
  const mode = args.has("detach") ? "detach" : args.has("wait") ? "wait" : "stream";
  const result: TurnResult = { thread_id: req.thread?.id, handle: req.thread?.handle, status: "completed", text: "" };
  const posts = new Posts();
  let printed = false;
  // The last post printed; the prose's end is read from the text.
  let lastPost: string | undefined;
  // Spaced as ``threads output`` joins a turn's posts.
  const show = (said: string[]) => {
    for (const post of said) {
      const words = printable(post);
      if (printed) process.stdout.write("\n\n");
      process.stdout.write(words);
      printed = true;
      lastPost = words;
    }
  };
  let ended = false;
  for await (const frame of events(ctx.api, req.method, req.path, { body: req.body })) {
    if (mode === "stream" && json) process.stdout.write(`${JSON.stringify({ event: frame.event, ...frame.data })}\n`);
    apply(result, frame);
    posts.read(frame);
    ended ||= TERMINAL.has(frame.event);
    if (mode === "stream" && !json) {
      // A bot's prose once it has posted is its working, not its reply.
      const words = posts.any ? "" : printable(answerText(frame));
      if (words) {
        process.stdout.write(words);
        printed = true;
      }
      show(posts.next());
    }
    if (result.status !== "completed" || (mode === "detach" && result.thread_id && result.run_id)) break;
  }
  if (mode === "stream" && !json) show(posts.next(true));
  if (printed && !(lastPost ?? result.text).endsWith("\n")) process.stdout.write("\n");
  // The turn's answer as ``threads output`` reads it once the turn settles.
  const said = posts.all();
  if (said.length) result.text = said.join("\n\n");
  const named = mode === "detach" && result.thread_id && result.run_id;
  if (!ended && !named) result.status = "disconnected";
  // A turn that names no thread makes one: its handle comes from its title
  // call, after the stream's first frame, so it is read once the turn has its id.
  if (!req.thread && result.thread_id && !result.handle) result.handle = await newHandle(ctx.api, result.thread_id);

  if (mode === "detach" && result.status === "completed") {
    const { thread_id, handle, run_id } = result;
    print(json, { thread_id, handle, run_id, status: "detached" }, () => `Started turn ${run_id} on thread ${handle ?? thread_id}.`);
    return Exit.ok;
  }
  if (mode !== "stream") print(json, result, () => result.text.trim());
  const thread = result.handle ?? result.thread_id ?? "<thread>";
  if (result.interrupt) process.stderr.write(printable(describeInterrupt(thread, result.interrupt)));
  if (result.status === "failed") process.stderr.write(printable(`Turn failed: ${result.error}\n${recoveryHint(thread, result.recovery)}`));
  if (result.status === "completed" && result.reply_end) process.stderr.write(`${REPLY_ENDS[result.reply_end]}\n`);
  if (result.status === "cancelled") process.stderr.write("Turn cancelled.\n");
  if (result.status === "disconnected") {
    const follow = result.thread_id ? ` Follow it with: ${CLI_NAME} threads follow ${thread}` : "";
    process.stderr.write(printable(`The stream closed before the turn ended.${follow}\n`));
  }
  if (mode !== "detach" && result.thread_id && !json) process.stderr.write(printable(`thread ${thread}\n`));
  if (result.status === "interrupted") return Exit.paused;
  if (result.status === "disconnected") return Exit.error;
  return result.status === "failed" || result.status === "cancelled" ? Exit.failed : Exit.ok;
}

/** A new thread's handle once its title call has written it, or the
 *  placeholder the server gives it past the wait; none where threads have
 *  no handles, or when the read fails, and the thread is shown by its id. */
async function newHandle(api: Api, thread: string): Promise<string | undefined> {
  try {
    const found = await api.json<{ handle?: string | null }>("GET", p`/api/v1/threads/by-handle/${thread}`, {
      query: { wait: HANDLE_WAIT_S },
    });
    return found.handle ?? undefined;
  } catch {
    return undefined;
  }
}

async function* events(api: Api, method: string, path: string, opts: RequestOptions): AsyncGenerator<SseFrame> {
  const res = await api.send(method, path, { ...opts, accept: "text/event-stream" });
  if (!res.body) throw new CliError("The server sent no stream", Exit.error);
  try {
    yield* frames(res.body);
  } finally {
    await res.body.cancel().catch(() => {});
  }
}

/** The words of the agent's reply a frame carries: its text, not its
 *  reasoning or the signals around it, which share the event name. */
export function answerText(frame: SseFrame): string {
  if (frame.event !== "message_chunk") return "";
  const { content, content_type: kind } = frame.data;
  if (typeof content !== "string") return "";
  return kind === undefined || kind === "text" ? content : "";
}

/** What a bot posted in its own conversation, read off the stream by the
 *  rule ``threads output`` reads it by (``posted_messages`` in
 *  src/server/services/history/committed.py): a main-lane ``send_message``
 *  call with text and no target, whose result carries the
 *  ``conversation_message`` artifact. A send to a chat app names a target; a
 *  refused one's result has no artifact. */
class Posts {
  /** Each such call's text by id, in call order. */
  private readonly texts = new Map<string, string>();
  /** Whether each answered call posted, by id. */
  private readonly answered = new Map<string, boolean>();
  private released = 0;

  read(frame: SseFrame): void {
    const d = frame.data;
    if (typeof d.agent === "string" && d.agent.startsWith("task:")) return;
    if (frame.event === "tool_calls" && Array.isArray(d.tool_calls)) {
      for (const c of d.tool_calls as Record<string, unknown>[]) {
        const args = (c?.args ?? {}) as Record<string, unknown>;
        const { text, target } = args;
        if (c?.name !== "send_message" || typeof c.id !== "string" || this.texts.has(c.id)) continue;
        if (typeof text !== "string" || !text.trim() || (typeof target === "string" && target.trim())) continue;
        this.texts.set(c.id, text);
      }
    } else if (frame.event === "tool_call_result" && typeof d.tool_call_id === "string") {
      const artifact = d.artifact as { type?: unknown } | null | undefined;
      this.answered.set(d.tool_call_id, artifact?.type === "conversation_message");
    }
  }

  get any(): boolean {
    return [...this.texts.keys()].some((id) => this.answered.get(id));
  }

  all(): string[] {
    return [...this.texts].filter(([id]) => this.answered.get(id)).map(([, text]) => text);
  }

  /** The posts confirmed since the last call, in call order: one waits for
   *  every earlier send's answer, so the stream prints them as ``all`` reads
   *  them. ``end`` takes the rest, past sends never answered. */
  next(end = false): string[] {
    const sends = [...this.texts];
    const out: string[] = [];
    for (; this.released < sends.length; this.released++) {
      const [id, text] = sends[this.released]!;
      if (!this.answered.has(id) && !end) break;
      if (this.answered.get(id)) out.push(text);
    }
    return out;
  }
}

/** The frames a turn's stream ends on, one of which it always sends. */
const TERMINAL = new Set(["interrupt", "error", "retry", "run_end"]);

const REPLY_ENDS = {
  length: "The reply was cut off at the model's output limit.",
  refusal: "The model declined to finish its reply.",
};

/** How a frame says the main agent's model call ended; undefined when it says nothing. */
function callEnd(frame: SseFrame): string | undefined {
  const d = frame.data;
  if (typeof d.agent === "string" && d.agent.startsWith("task:")) return undefined;
  if (frame.event === "tool_calls") return typeof d.early_end === "string" ? d.early_end : "tool_calls";
  return frame.event === "message_chunk" && typeof d.finish_reason === "string" ? d.finish_reason : undefined;
}

function apply(result: TurnResult, frame: SseFrame): void {
  const d = frame.data;
  const end = callEnd(frame);
  if (end === "length" || end === "refusal") result.reply_end = end;
  // Calls finish with one frame more, which says nothing of how they stopped.
  else if (end && !(frame.event === "message_chunk" && end === "tool_calls")) delete result.reply_end;
  switch (frame.event) {
    case "metadata":
    case "thread_created":
      if (typeof d.thread_id === "string") result.thread_id = d.thread_id;
      if (typeof d.run_id === "string") result.run_id = d.run_id;
      if (typeof d.handle === "string") result.handle = d.handle;
      break;
    case "message_chunk":
      result.text += answerText(frame);
      break;
    case "interrupt":
      result.status = "interrupted";
      if (typeof d.thread_id === "string") result.thread_id ??= d.thread_id;
      result.interrupt = interruptOf(d);
      break;
    // A retry frame is the server giving up on this run too: it has ended
    // the run as failed, and nothing more comes on this stream.
    case "retry":
    case "error":
      result.status = "failed";
      if (typeof d.thread_id === "string") result.thread_id ??= d.thread_id;
      if (typeof d.run_id === "string") result.run_id ??= d.run_id;
      result.error = String(d.message ?? d.error ?? d.content ?? "The turn failed");
      if (typeof d.recovery === "string") result.recovery = d.recovery;
      break;
    // The run's own verdict, last on the stream: a run can end failed or
    // cancelled with no error frame before it.
    case "run_end":
      if (result.status !== "completed") break;
      if (d.outcome === "cancelled") result.status = "cancelled";
      else if (d.outcome === "error") {
        result.status = "failed";
        result.error = "The turn failed";
      }
      break;
  }
}

function recoveryHint(thread: string, recovery: string | undefined): string {
  if (recovery === "retry") return `Retry it with: ${CLI_NAME} threads retry ${thread}\n`;
  if (recovery === "resend") return "It never started; send the message again.\n";
  return "";
}

function interruptOf(d: Record<string, unknown>): Interrupt {
  return {
    interrupt_id: String(d.interrupt_id ?? ""),
    kind: typeof d.kind === "string" ? d.kind : undefined,
    action_requests: Array.isArray(d.action_requests) ? (d.action_requests as ActionRequest[]) : [],
  };
}

/** What the thread is waiting on now, read from the server: the newest page
 *  of its replay ends with the interrupts pending at its tip, and only those,
 *  since the newest turn carries no answered ones. ``wanted`` picks one of
 *  several by id; otherwise the last, as the live stream would have shown. */
export async function pendingInterrupt(api: Api, ref: ThreadRef, wanted?: string): Promise<Interrupt> {
  let pending: Interrupt | undefined;
  for await (const frame of events(api, "GET", p`/api/v1/threads/${ref.id}/messages/replay`, { query: { limit: 1 } })) {
    if (frame.event !== "interrupt") continue;
    const interrupt = interruptOf(frame.data);
    if (!wanted || interrupt.interrupt_id === wanted) pending = interrupt;
  }
  if (!pending) {
    const what = wanted ? `an answer to ${wanted}` : "an answer";
    throw new CliError(`Thread ${shownAs(ref)} is not waiting for ${what}`, Exit.conflict);
  }
  return pending;
}

/** An order waits for a verdict only the app may give, since the server
 *  refuses one from any token (``order_decision_forbidden``). An answer of
 *  the usual shape would reach the order's middleware as no verdict, which
 *  it takes as a refusal: an approval would turn the order down. Each of its
 *  requests carries the order's ledger attempt, in case the kind is lost. */
export function isOrder(interrupt: Interrupt): boolean {
  return interrupt.kind === "order_approval" || interrupt.action_requests.some((r) => "attempt_id" in r);
}

/** What the agent is waiting on, and the command that answers it. */
export function describeInterrupt(thread: string, interrupt: Interrupt): string {
  const requests = interrupt.action_requests;
  if (isOrder(interrupt)) {
    const orders = requests.map((r) => `  ${String(r.description ?? r.name ?? "an order")}\n`).join("");
    return `The agent is waiting for you to approve an order:\n${orders}Approve or reject it in the ${displayName} app.\n`;
  }
  const question = requests.find((r) => r.type === "ask_user_question");
  if (question) {
    const options = Array.isArray(question.options) ? question.options.map(String) : [];
    return (
      `The agent asks: ${String(question.question ?? "")}\n` +
      (options.length ? `  options: ${options.join(" | ")}\n` : "") +
      `Answer with: ${CLI_NAME} threads approve ${thread} --message "<answer>"  (${CLI_NAME} threads reject ${thread} skips it)\n`
    );
  }
  const actions = requests
    .map((r) => String(r.description ?? r.name ?? r.type ?? ""))
    .filter(Boolean)
    .map((line) => `  ${line}\n`)
    .join("");
  return (
    `The agent is waiting for approval:\n${actions}` +
    `Answer with: ${CLI_NAME} threads approve ${thread}  (${CLI_NAME} threads reject ${thread} --message "<why>" refuses it)\n`
  );
}
