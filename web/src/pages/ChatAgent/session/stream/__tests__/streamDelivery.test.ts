/**
 * When a frame reaches its handler, over the real transport: at the read that
 * completed it. Later is a frame lost to whoever closes the stream in between,
 * handled after its owner is gone, or taken for news that has only just come.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { streamFetch } from '../../../utils/api/transport';
import { streamStatusEvents } from '../../../utils/api/statusStream';
import { ThreadStreamMux, type ThreadMuxSink } from '../threadStreamMux';

vi.mock('@/lib/authToken', () => ({ getAuthHeaders: () => Promise.resolve({}), bearerTokenOf: () => null, refreshAccessToken: () => Promise.resolve(false) }));

type Read = ReadableStreamReadResult<Uint8Array>;

/** A response whose reads settle when the test says. */
function wire() {
  const waiting: { resolve: (read: Read) => void; reject: (error: unknown) => void }[] = [];
  const next = () => {
    const read = waiting.shift();
    if (!read) throw new Error('nobody is reading');
    return read;
  };
  const reader = {
    read: () => new Promise<Read>((resolve, reject) => { waiting.push({ resolve, reject }); }),
    cancel: () => { waiting.splice(0).forEach((read) => read.resolve({ done: true, value: undefined })); return Promise.resolve(); },
  };
  return {
    response: { ok: true, status: 200, url: '', headers: new Headers(), body: { getReader: () => reader } } as unknown as Response,
    send: (text: string) => next().resolve({ done: false, value: new TextEncoder().encode(text) }),
    fail: (error: unknown) => next().reject(error),
  };
}

const settle = () => vi.advanceTimersByTimeAsync(0);
const aborted = () => new DOMException('gone', 'AbortError');

beforeEach(() => {
  vi.useFakeTimers();
  globalThis.fetch = vi.fn();
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('a chat stream', () => {
  // The idle report-back watch closes a stream it takes for finished, and what
  // the closing read had left out would be missing from the answer for good.
  it('has handled a whole payload before its owner closes it', async () => {
    const { response, send, fail } = wire();
    vi.mocked(globalThis.fetch).mockResolvedValue(response);
    const events: unknown[] = [];
    const stream = streamFetch('/s', {}, (event) => events.push(event));
    await settle();
    send('data: {"n":1}\n\ndata: {"n":2}\n');
    await settle();
    fail(aborted());
    await expect(stream).resolves.toMatchObject({ aborted: true });
    expect(events).toEqual([{ n: 1 }, { n: 2 }]);
  });
});

describe('teardown right after a read', () => {
  it.each([
    ['chat', (heard: () => void) => void streamFetch('/s', {}, heard)],
    ['computer status', (heard: () => void) => void streamStatusEvents('/e', heard, new AbortController().signal)],
  ])('comes after the frame it brought: %s', async (_, start) => {
    const { response, send } = wire();
    vi.mocked(globalThis.fetch).mockResolvedValue(response);
    const order: string[] = [];
    start(() => order.push('frame'));
    await settle();
    send('event: status\ndata: {"status":"starting"}\n\n');
    // One turn for the read itself: main's readers handle the frame in it.
    await Promise.resolve();
    order.push('teardown');
    await settle();
    expect(order).toEqual(['frame', 'teardown']);
  });
});

describe('the gap a thread stream reports when it reconnects', () => {
  const sink: ThreadMuxSink = { onTaskEvent: () => {}, onTaskRunOpened: () => {}, onTaskRunClosed: () => {} };

  // The server looks that far back for runs the page never heard of.
  it('starts before a frame that was slow to arrive', async () => {
    const first = wire();
    const fetched = vi.mocked(globalThis.fetch).mockResolvedValueOnce(first.response).mockReturnValue(new Promise(() => {}));
    const mux = new ThreadStreamMux('th-1');
    mux.attach(sink, Date.now());
    await settle();
    first.send('event: chan_open\ndata: {"chan":"run:r1","lane":"task:t1",');
    await vi.advanceTimersByTimeAsync(30_000);
    first.send('"mode":"replay"}');
    await vi.advanceTimersByTimeAsync(1_000);
    first.fail(new TypeError('network error'));
    await vi.advanceTimersByTimeAsync(5_000);
    const url = new URL(String(fetched.mock.calls[1]?.[0]), 'http://x');
    expect(Number(url.searchParams.get('since_age_s'))).toBeGreaterThanOrEqual(31);
    mux.detach();
  });

  it.each(['', '\n', '\n\n'])('starts when the last frame came, not when the connection was found dead (%j after it)', async (ending) => {
    for (const end of ['found silent', 'broken'] as const) {
      const first = wire();
      const fetched = vi.mocked(globalThis.fetch).mockReset().mockResolvedValueOnce(first.response).mockReturnValue(new Promise(() => {}));
      const mux = new ThreadStreamMux('th-1');
      mux.attach(sink);
      await settle();
      first.send(`event: attached\ndata: {}${ending}`);
      // The silence watch gives up on its own at about 90 seconds.
      await vi.advanceTimersByTimeAsync(80_000);
      if (end === 'broken') first.fail(new TypeError('network error'));
      await vi.advanceTimersByTimeAsync(20_000);
      const url = new URL(String(fetched.mock.calls[1]?.[0]), 'http://x');
      expect(Number(url.searchParams.get('since_age_s'))).toBeGreaterThanOrEqual(80);
      mux.detach();
    }
  });
});

describe('a thread stream', () => {
  const chan = (event: string, extra = '') => `event: ${event}\ndata: {"chan":"run:r1"${extra}}\n`;
  const entry = (n: number) => `id: run:r1#${n}-0\nevent: message_chunk\ndata: ${JSON.stringify({
    run_id: 'r1', seq: `${n}-0`, lane: 'task:t1', type: 'message_chunk', payload: { seq: n, event: 'message_chunk', data: { agent: 'task:t1', content: `c${n}` } },
  })}\n`;

  function open() {
    const conn = wire();
    vi.mocked(globalThis.fetch).mockResolvedValueOnce(conn.response).mockReturnValue(new Promise(() => {}));
    const events: Record<string, unknown>[] = [];
    const mux = new ThreadStreamMux('th-1');
    mux.attach({ onTaskEvent: (event) => { events.push(event); }, onTaskRunOpened: () => {}, onTaskRunClosed: () => {} });
    return { ...conn, events, mux };
  }

  // Backlog replay gives up after a few seconds, counted from the open.
  it('opens a channel at the blank line, so a slow one still replays its backlog as such', async () => {
    const { send, events, mux } = open();
    await settle();
    send(chan('chan_open', ',"lane":"task:t1","mode":"replay"'));
    await vi.advanceTimersByTimeAsync(7_000);
    send(`\n${entry(1)}\n`);
    await settle();
    expect(events).toMatchObject([{ content: 'c1', _replay: true }]);
    mux.detach();
  });

  it('applies the frame a dropped connection had all but finished', async () => {
    const { send, fail, events, mux } = open();
    await settle();
    send(`${chan('chan_open', ',"lane":"task:t1","mode":"replay"')}\n${entry(1)}\n${entry(2)}`);
    await settle();
    expect(events).toMatchObject([{ content: 'c1' }]);
    fail(new TypeError('network error'));
    await settle();
    expect(events).toMatchObject([{ content: 'c1' }, { content: 'c2' }]);
    mux.detach();
  });
});
