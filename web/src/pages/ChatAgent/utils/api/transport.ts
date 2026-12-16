/**
 * SSE/stream transport plumbing: auth headers for raw fetch, the shared
 * streamFetch/postSSEStream readers, and Content-Location parsers.
 * Package-internal — the barrel does not re-export streamFetch/postSSEStream.
 */
import { api } from '@/api/client';
import { authSessionCheck } from '@/lib/authResets';
import { getAuthHeaders } from '@/lib/authToken';
import { holdReload } from '@/lib/reloadHolds';
import { RUN_STREAM_BEAT_MS, watchStreamSilence, type StreamSilenceWatch } from '@/lib/streamSilence';
import { noteIfSuspended } from '@/lib/accountSuspension';
import { edgeBlockKind, edgeBlockMessage, noteEdgeBlock, type EdgeBlockKind } from '@/lib/edgeBlock';

export const baseURL = api.defaults.baseURL;

/**
 * Bearer headers for this package's raw fetch() calls (SSE streams).
 *
 * Re-exported, not reimplemented: the pre-expiry margin and the one shared
 * refresh live in `lib/authToken`, so a reconnect loop calling this per attempt
 * costs no extra refreshes and no caller can grow a private margin again.
 */
export { getAuthHeaders };

/**
 * Parse a `run_id` query parameter out of a backend `Content-Location` header
 * value such as `/api/v1/threads/{tid}/messages/stream?run_id={uuid}`.
 * Returns `null` when the value is missing or has no `run_id` param.
 */
export function parseRunIdFromContentLocation(
  contentLocation: string | null | undefined,
): string | null {
  if (!contentLocation) return null;
  const qIdx = contentLocation.indexOf('?');
  if (qIdx === -1) return null;
  try {
    const params = new URLSearchParams(contentLocation.slice(qIdx + 1));
    const runId = params.get('run_id');
    return runId && runId.length > 0 ? runId : null;
  } catch {
    return null;
  }
}

/**
 * Parse the `{tid}` path segment out of a backend `Content-Location` header
 * value such as `/api/v1/threads/{tid}/messages/stream?run_id={uuid}`.
 * Lets a new-thread send latch the server-assigned thread id from the response
 * headers — before the first SSE event — so an early stop can still cancel it.
 * Returns `null` when the value is missing or doesn't match the expected shape.
 */
export function parseThreadIdFromContentLocation(
  contentLocation: string | null | undefined,
): string | null {
  if (!contentLocation) return null;
  const match = contentLocation.match(/\/threads\/([^/?]+)\//);
  const tid = match?.[1];
  if (!tid || tid.length === 0) return null;
  try {
    return decodeURIComponent(tid);
  } catch {
    // Malformed percent-encoding (e.g. "%ZZ") throws URIError. The contract is
    // non-throwing/return-null for unusable input — a bad id can't be latched.
    return null;
  }
}

/**
 * A refused stream request. `reason` is set only where its words were written
 * for the reader (the server's message, or this client's own sentence for a
 * refusal it words itself), so a surface can show it without guessing from
 * the message whether it is a transport line.
 */
export type StreamRequestError = Error & { status?: number; errorInfo?: Record<string, unknown>; reason?: string };

export interface StreamResult {
  disconnected: boolean;
  aborted: boolean;
  contentLocation: string | null;
  /** The page came back to find the stream quiet, which says nothing against the link. */
  silentOnReturn?: boolean;
}

export interface KeptAlive {
  beatMs: number;
}

export async function streamFetch(
  url: string,
  opts: RequestInit,
  onEvent: (event: Record<string, unknown>) => void,
  onHeaders?: (contentLocation: string | null) => void,
  // For a stream whose server keeps it alive; a replay just ends.
  keptAlive?: KeptAlive,
): Promise<StreamResult> {
  const sameSession = authSessionCheck();
  let res: Response;
  try {
    res = await fetch(`${baseURL}${url}`, opts);
  } catch (error: unknown) {
    // An AbortController.abort() during the initial fetch (e.g. the user hit
    // stop before the response headers arrived) surfaces as AbortError (a
    // DOMException, which is not always an Error instance — match on name).
    // Treat it as an intentional stop rather than a network failure so callers
    // don't show an error toast or run double cleanup.
    if ((error as { name?: string })?.name === 'AbortError') {
      return { disconnected: false, aborted: true, contentLocation: null };
    }
    throw error;
  }
  // Snapshot Content-Location before body errors so callers can recover the
  // canonical reconnect URL (carries ?run_id=…) even when a 4xx aborts later.
  const contentLocation = res.headers.get('Content-Location');
  // Notify the caller of headers IMMEDIATELY — well before any SSE body byte —
  // so the run_id can be latched before the first `metadata` event arrives.
  // Closes the reconnect race window between "clear stale run_id" and "new
  // turn's first metadata frame" (see useChatMessages.resumeWithHitlResponse).
  if (onHeaders) {
    try {
      onHeaders(contentLocation);
    } catch (e) {
      console.warn('[api] onHeaders callback threw', e);
    }
  }
  if (!res.ok) {
    // Handle 429 (rate limit) with structured detail
    if (res.status === 429) {
      let detail: Record<string, unknown> = {};
      try { detail = await res.json(); } catch { /* ignore */ }
      const err: StreamRequestError & { rateLimitInfo?: Record<string, unknown>; retryAfter?: number | null } =
        new Error((detail?.detail as Record<string, unknown>)?.message as string || 'Rate limit exceeded');
      err.status = 429;
      err.reason = err.message;
      err.rateLimitInfo = (detail?.detail as Record<string, unknown>) || {};
      err.retryAfter = parseInt(res.headers.get('Retry-After') as string, 10) || null;
      throw err;
    }
    // Handle 413 (payload too large) with user-friendly message
    if (res.status === 413) {
      const err: StreamRequestError = new Error('Files too large. Try smaller files or fewer attachments.');
      err.status = 413;
      err.reason = err.message;
      throw err;
    }
    const edge = edgeBlockKind(res.status, (name) => res.headers.get(name));
    if (edge) {
      if (sameSession()) noteEdgeBlock(edge, opts.method || 'GET', url, res.headers.get('cf-ray'));
      const err: StreamRequestError & { edgeBlocked?: EdgeBlockKind } = new Error(edgeBlockMessage(edge));
      err.status = res.status;
      err.reason = err.message;
      err.edgeBlocked = edge;
      throw err;
    }
    // Handle 404 specifically for history replay (expected for new threads)
    if (res.status === 404 && url.includes('/replay')) {
      throw new Error(`HTTP error! status: ${res.status}`);
    }
    // Read response body for error detail
    let detail = '';
    // Only a structured message or a plain-text detail is the server talking
    // to the reader; a detail printed as JSON is not.
    let reason: string | null = null;
    let errorInfo: Record<string, unknown> | null = null;
    const text = await res.text().catch(() => '');
    try {
      const body = JSON.parse(text);
      if (body?.detail && typeof body.detail === 'object' && 'message' in body.detail) {
        // Structured error detail (e.g., { message, type, link })
        errorInfo = body.detail as Record<string, unknown>;
        detail = (errorInfo.message as string) || '';
        reason = typeof errorInfo.message === 'string' ? errorInfo.message : null;
      } else {
        detail = typeof body?.detail === 'string' ? body.detail : JSON.stringify(body?.detail || body);
        reason = typeof body?.detail === 'string' ? body.detail : null;
      }
    } catch { /* ignore parse errors */ }
    if (res.status === 403) noteIfSuspended(errorInfo);
    console.error(`[api] ${opts.method || 'GET'} ${url} failed:`, res.status, detail);
    const err: StreamRequestError = new Error(detail || `HTTP error! status: ${res.status}`);
    err.status = res.status;
    if (errorInfo) err.errorInfo = errorInfo;
    if (reason?.trim()) err.reason = reason;
    throw err;
  }

  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let ev: { id?: string; event?: string } = {};
  let silent = false;
  let silentOnReturn = false;
  const silence: StreamSilenceWatch | null = keptAlive
    ? watchStreamSilence(keptAlive.beatMs, (onReturn) => {
        silent = true;
        silentOnReturn = onReturn;
        void reader.cancel().catch(() => undefined);
      })
    : null;
  const processLine = (line: string) => {
    if (line.startsWith('id: ')) ev.id = line.slice(4).trim();
    else if (line.startsWith('event: ')) ev.event = line.slice(7).trim();
    else if (line.startsWith('data: ')) {
      try {
        const d = JSON.parse(line.slice(6));
        if (ev.event) d.event = ev.event;
        if (ev.id != null) d._eventId = parseInt(ev.id, 10) || ev.id;
        onEvent(d);
      } catch (e: unknown) {
        console.warn('[api] SSE parse error', e, line);
      }
      ev = {};
    } else if (line.trim() === '') ev = {};
  };

  let disconnected = false;
  let aborted = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      silence?.heard();
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split('\n');
      buffer = lines.pop() || '';
      lines.forEach(processLine);
    }
    // Process any remaining buffer
    buffer.split('\n').forEach(processLine);
  } catch (error: unknown) {
    // An AbortController.abort() on the reader (the user hit stop) surfaces as
    // AbortError (a DOMException — match on name, not instanceof Error). This
    // is an INTENTIONAL stop, not a failure — return an aborted marker so
    // callers skip reconnect/error-toast/double-cleanup.
    if ((error as { name?: string })?.name === 'AbortError') {
      aborted = true;
    } else if (error instanceof Error && error.name === 'TypeError') {
      // iOS Safari freezes a backgrounded tab and tears down its connection,
      // rejecting reader.read() with "Load failed" / "The network connection was
      // lost." — neither reliably contains "network", so the old substring guard
      // re-threw it and surfaced a dead-end error banner with no reconnect. Per
      // the Streams/Fetch spec, reader.read() only rejects with a TypeError on a
      // transport-level network error; the loop body (decode/split/processLine,
      // which guards its own JSON.parse) won't otherwise throw one. So treat any
      // TypeError here as a dropped stream and route it into the reconnect path.
      console.warn('[api] Stream interrupted (transport error):', error.message);
      disconnected = true;
    } else {
      throw error;
    }
  } finally {
    silence?.stop();
  }
  if (silent) return { disconnected: true, aborted, contentLocation, silentOnReturn };
  return { disconnected, aborted, contentLocation };
}

/**
 * Shared POST→SSE plumbing for the three send paths (new/continue, retry, HITL
 * resume): attaches auth headers, streams the response, and latches the run/thread
 * id out of the `Content-Location` header with its first frame past a hold. The three callers
 * differ only in path + body.
 */
export async function postSSEStream(
  path: string,
  body: unknown,
  opts: {
    onEvent: (event: Record<string, unknown>) => void;
    onRunIdResolved?: ((runId: string, threadId: string | null) => void) | null;
    signal?: AbortSignal | null;
  },
): Promise<StreamResult> {
  const { onRunIdResolved, signal } = opts;
  // A send holds the stale-build reload until the server has the message, a
  // token refresh before it included. Its headers say nothing of that, since
  // the server beats through setup and they come ahead of admission, and nor do
  // setup's own frames: a reload then would cancel the send. So the reload waits
  // for the run's first frame or a steer's receipt. The run the headers name may
  // never start, so the caller learns of it only with the first frame past a
  // hold, which is the one setup frame sent ahead of the run's row.
  const release = holdReload();
  let runLocation: string | null = null;
  try {
    const authHeaders = await getAuthHeaders();
    // A retransmit that raced past the route's duplicate check is refused in
    // the stream, by the same answer the route gives as a 409. It reaches the
    // caller as that 409, so one recovery handles both: the stream's turn is
    // the copy that arrived, not a failure of this one.
    let duplicate: Record<string, unknown> | null = null;
    const onEvent = (event: Record<string, unknown>) => {
      if (event.event === 'metadata' || event.event === 'steering_accepted') release();
      if (event.event !== 'turn_held') {
        const runId = parseRunIdFromContentLocation(runLocation);
        if (runId && onRunIdResolved) onRunIdResolved(runId, parseThreadIdFromContentLocation(runLocation));
        runLocation = null;
      }
      if (event.event === 'error' && event.code === 'duplicate_request') {
        duplicate = event;
        return;
      }
      opts.onEvent(event);
    };
    const result = await streamFetch(
      path,
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'text/event-stream',
          ...authHeaders,
        },
        body: JSON.stringify(body),
        ...(signal ? { signal } : {}),
      },
      onEvent,
      (contentLocation) => {
        runLocation = contentLocation;
      },
      { beatMs: RUN_STREAM_BEAT_MS },
    );
    if (duplicate && !result.aborted) throw duplicateRequestError(duplicate);
    return result;
  } finally {
    release();
  }
}

/** The route's 409 for a frame carrying the same refusal. The frame names the
 * copy's thread as `run_thread_id`, which a first message that minted a second
 * thread before START refused it tells apart from the thread it streamed on. */
function duplicateRequestError(frame: Record<string, unknown>): Error & { status: number; errorInfo: Record<string, unknown> } {
  const message = typeof frame.error === 'string' ? frame.error : '';
  const errorInfo: Record<string, unknown> = { code: 'duplicate_request', message };
  if (typeof frame.run_id === 'string' && frame.run_id) {
    errorInfo.run_id = frame.run_id;
    errorInfo.run_status = frame.run_status;
    if (typeof frame.turn_index === 'number') errorInfo.turn_index = frame.turn_index;
    errorInfo.retryable = frame.retryable;
    errorInfo.thread_id = frame.run_thread_id || frame.thread_id;
    if (frame.steered === true) errorInfo.steered = true;
  }
  return Object.assign(new Error(message || 'HTTP error! status: 409'), { status: 409, errorInfo, ...(message.trim() ? { reason: message } : {}) });
}
