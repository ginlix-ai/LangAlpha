import { afterEach, beforeEach, describe, it, expect, vi } from 'vitest';
import {
  describeBrowserCommand,
  encodeInput,
  KEYFRAME_REQUEST,
  readStreamMessage,
  readVideoChunk,
  STREAM_FPS,
  streamSocketUrl,
  VIDEO_BEAT_MS,
  VIDEO_CODEC,
  videoSocketUrl,
  type BrowserRelease,
} from '../browserProtocol';
import type { BrowserPhase } from '../browserPhase';
import type { BrowserPage } from '@/lib/desktop';
import { BrowserViewSession, type BrowserControl } from '../browserStream';
import { fakeNativeHost } from './fakeNativeHost';
import { BrowserUseWatch } from '../../../session/stream/browserUse';
import type {
  BrowserCloseRefusal,
  BrowserControlAction,
  BrowserFit,
  BrowserFitAnswer,
  BrowserNavigated,
  BrowserNavigation,
  BrowserNavigateRefusal,
  BrowserViewAnswer,
  BrowserViewWant,
} from '../../../utils/api/sandbox';

let sockets: FakeSocket[] = [];

class FakeSocket {
  static OPEN = 1;
  readyState = FakeSocket.OPEN;
  binaryType = 'blob';
  sent: string[] = [];
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  closed = false;
  constructor(readonly url: string) { sockets.push(this); }
  send(data: string) { this.sent.push(data); }
  close() { this.closed = true; }
}

class FakeImage {
  naturalWidth = 960;
  naturalHeight = 433;
  onload: (() => void) | null = null;
  onerror: (() => void) | null = null;
  set src(_: string) { this.onload?.(); }
}

beforeEach(() => {
  sockets = [];
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
  vi.stubGlobal('WebSocket', FakeSocket);
  vi.stubGlobal('Image', FakeImage);
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

/** Runs the next timer due, as a retry, a linger or a renewal would wait for. */
const nextTimer = () => { vi.advanceTimersToNextTimer(); };

function harness(answers: BrowserViewAnswer[]) {
  const ask = vi.fn(async (_want: BrowserViewWant) => answers.shift() ?? { state: 'idle' as const });
  const control = vi.fn(async (_holder: string, action: BrowserControlAction, _releases?: BrowserRelease[]) => action !== 'release');
  const fit = vi.fn(async (_viewer: string, _size: BrowserFit): Promise<BrowserFitAnswer> => ({ size: _size, kept: false }));
  const close = vi.fn(async (_viewer: string): Promise<BrowserCloseRefusal | null> => null);
  /** The actions sent, which the hold's tests read in order. */
  const actions = () => control.mock.calls.map(([, action]) => action);
  const session = new BrowserViewSession();
  const phases: BrowserPhase[] = [];
  const controls: BrowserControl[] = [];
  session.subscribe(() => {
    const { phase, control } = session.getSnapshot();
    if (phases.at(-1) !== phase) phases.push(phase);
    if (controls.at(-1) !== control) controls.push(control);
  });
  const navigate = vi.fn(
    async (_holder: string, _navigation: BrowserNavigation): Promise<BrowserNavigateRefusal | BrowserNavigated | null> => null,
  );
  const watch = (computer: string | null = 'computer-1') => session.watch({ ask, control, fit, close, navigate, local: false, computer });
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  return { session, watch, sockets, phases, ask, control, fit, close, navigate, actions, controls, settle };
}

const NO_MODIFIERS = { alt: false, ctrl: false, meta: false, shift: false };
const running = (url = 'https://view.example.com/b/tok'): BrowserViewAnswer => ({ state: 'running', url });
const frame = (seq = 1) => ({ data: JSON.stringify({ type: 'frame', seq, data: 'AAAA', metadata: { deviceWidth: 1280 } }) });

describe('BrowserViewSession', () => {
  it('goes live on a frame and acks it', async () => {
    const { watch, session, sockets, phases, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame(7));
    expect(phases.at(-1)).toBe('live');
    expect(JSON.parse(sockets[0].sent[0])).toEqual({ type: 'ack', seq: 7 });
    expect(session.getSnapshot().frame).toEqual({ width: 960, height: 433, pageWidth: 1280 });
  });

  it('goes live on the page address alone, since a blank page paints no frame', async () => {
    const { watch, session, sockets, phases, settle } = harness([running()]);
    watch();
    await settle();
    expect(phases.at(-1)).toBe('connecting');
    sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'about:blank' }] }) });
    expect(phases.at(-1)).toBe('live');
    expect(session.getSnapshot().frame).toBeNull();
  });

  it('retries the same URL when a socket drops, which is a daemon restarting', async () => {
    const { watch, sockets, ask, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    expect(sockets[1].url).toBe(sockets[0].url);
    expect(ask).toHaveBeenCalledTimes(1);
  });

  it('drops a frame still decoding when its socket closed, on the old and the new connection', async () => {
    const decoding: FakeImage[] = [];
    vi.stubGlobal('Image', class extends FakeImage {
      constructor() { super(); decoding.push(this); }
      override set src(_: string) {}
    });
    const { watch, session, sockets, phases, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame(3));
    sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    expect(sockets).toHaveLength(2);
    decoding[0].onload?.();
    expect(phases.at(-1)).toBe('reconnecting');
    expect(session.getSnapshot().frame).toBeNull();
    expect(sockets[1].sent).toEqual([]);
  });

  it('keeps the newest frame on screen when an older one finishes loading after it, and acks both', async () => {
    const loading: FakeImage[] = [];
    vi.stubGlobal('Image', class extends FakeImage {
      constructor() { super(); loading.push(this); }
      override set src(_: string) {}
    });
    const { watch, session, sockets, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame(1));
    sockets[0].onmessage?.(frame(2));
    loading[1].naturalWidth = 1280;
    loading[1].naturalHeight = 800;
    loading[1].onload?.();
    loading[0].onload?.();
    expect(session.getSnapshot().frame).toEqual({ width: 1280, height: 800, pageWidth: 1280 });
    expect(sockets[0].sent.map((wire) => JSON.parse(wire))).toEqual([{ type: 'ack', seq: 2 }, { type: 'ack', seq: 1 }]);
  });

  it('asks the server again at once when revoked, since no retry can help', async () => {
    const { watch, sockets, ask, settle } = harness([running(), running('https://view.example.com/b/new')]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    sockets[0].onclose?.({ code: 1008 });
    await settle();
    sockets[1].onmessage?.(frame());
    expect(vi.getTimerCount()).toBe(0);
    expect(ask).toHaveBeenCalledTimes(2);
    expect(sockets[1].url).toContain('/b/new');
  });

  it('drops a stream that opened and never said what page it is on, and dials again', async () => {
    const { watch, sockets, phases, ask, settle } = harness([running()]);
    watch();
    await settle();
    expect(sockets[0].closed).toBe(false);
    nextTimer();
    expect(sockets[0].closed).toBe(true);
    sockets[0].onclose?.({ code: 1005 });
    expect(phases.at(-1)).toBe('reconnecting');
    nextTimer();
    expect(sockets).toHaveLength(2);
    expect(sockets[1].url).toBe(sockets[0].url);
    expect(ask).toHaveBeenCalledTimes(1);
  });

  it('keeps waiting for a first message that shows something when the first frame does not decode', async () => {
    vi.stubGlobal('Image', class extends FakeImage {
      override set src(_: string) { this.onerror?.(); }
    });
    const { watch, sockets, phases, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame(2));
    // Acknowledged, so the next frame comes, but nothing is on screen yet.
    expect(JSON.parse(sockets[0].sent[0])).toEqual({ type: 'ack', seq: 2 });
    expect(phases.at(-1)).toBe('connecting');
    nextTimer();
    expect(sockets[0].closed).toBe(true);
  });

  it('asks the server again, not the old address, when the agent was just seen opening the browser', async () => {
    const { session, watch, sockets, settle } = harness([
      running(), { state: 'idle' }, running('https://view.example.com/b/new'),
    ]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.poke();
    sockets[0].onclose?.({ code: 1008 });
    await settle();
    expect(session.getSnapshot().phase).toBe('idle');
    nextTimer();
    await settle();
    expect(sockets.at(-1)?.url).toContain('/b/new');
  });

  it('shows the browser as closed once retries run out and the server says so', async () => {
    const { watch, sockets, phases, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    for (let i = 0; i < 3; i += 1) {
      sockets[i].onclose?.({ code: 1006 });
      nextTimer();
    }
    sockets[3].onclose?.({ code: 1006 });
    await settle();
    expect(phases.at(-1)).toBe('idle');
  });

  function closedBrowser() {
    const h = harness([running()]);
    return {
      ...h,
      async dropUntilIdle() {
        h.watch();
        await h.settle();
        h.sockets[0].onmessage?.(frame());
        for (let i = 0; i < 3; i += 1) {
          h.sockets[i].onclose?.({ code: 1006 });
          nextTimer();
        }
        h.sockets[3].onclose?.({ code: 1006 });
        await h.settle();
      },
    };
  }

  it('goes on trying the old URL behind idle, and goes live if a slow restart lands', async () => {
    const { session, sockets, phases, ask, dropUntilIdle } = closedBrowser();
    await dropUntilIdle();
    const asks = ask.mock.calls.length;
    nextTimer();
    expect(sockets[4].url).toBe(sockets[0].url);
    expect(phases.at(-1)).toBe('idle');
    sockets[4].onclose?.({ code: 1006 });
    nextTimer();
    expect(phases.at(-1)).toBe('idle');
    sockets[5].onmessage?.(frame());
    expect(phases.at(-1)).toBe('live');
    expect(ask.mock.calls.length).toBe(asks);
    expect(session.getSnapshot().frame).not.toBeNull();
  });

  it('gives the old URL up once its bridge must have gone', async () => {
    const { sockets, phases, ask, dropUntilIdle } = closedBrowser();
    await dropUntilIdle();
    const asks = ask.mock.calls.length;
    for (let i = 0; i < 20 && vi.getTimerCount() > 0; i += 1) {
      nextTimer();
      sockets.at(-1)?.onclose?.({ code: 1006 });
    }
    expect(vi.getTimerCount()).toBe(0);
    expect(sockets.length).toBeLessThanOrEqual(4 + 9);
    expect(phases.at(-1)).toBe('idle');
    expect(ask.mock.calls.length).toBe(asks);
  });

  it('stops trying the old URL when someone opens the browser', async () => {
    const { session, sockets, ask, settle, dropUntilIdle } = closedBrowser();
    await dropUntilIdle();
    session.open();
    await settle();
    expect(ask).toHaveBeenLastCalledWith('start');
    const count = sockets.length;
    nextTimer();
    expect(sockets.length).toBe(count);
  });

  it('stops asking when the stream never answers, and offers a button', async () => {
    const answers = Array.from({ length: 6 }, () => running());
    const { watch, sockets, phases, ask, settle } = harness(answers);
    watch();
    await settle();
    for (let round = 0; round < 12 && phases.at(-1) !== 'failed'; round += 1) {
      sockets.at(-1)?.onclose?.({ code: 1006 });
      nextTimer();
      await settle();
    }
    expect(phases.at(-1)).toBe('failed');
    expect(ask.mock.calls.length).toBeLessThanOrEqual(3);
  });

  it('says an open was refused for memory, and tries again on the button or the agent', async () => {
    const { watch, session, sockets, phases, ask, settle } = harness([
      { state: 'idle' }, { state: 'low_memory' }, { state: 'low_memory' }, running(),
    ]);
    watch();
    await settle();
    session.open();
    await settle();
    expect(phases.at(-1)).toBe('low_memory');
    expect(sockets).toHaveLength(0);
    session.open();
    await settle();
    expect(ask.mock.calls.map(([want]) => want)).toEqual(['look', 'start', 'start']);
    session.poke();
    await settle();
    expect(phases.at(-1)).toBe('connecting');
  });

  it('carries what the server says of Xvfb from each answer, and clears it when an answer lacks it', async () => {
    const { watch, session, settle } = harness([{ state: 'idle', no_xvfb: 'apt' }, { state: 'idle' }]);
    expect(session.getSnapshot().noXvfb).toBeNull();
    watch();
    await settle();
    expect(session.getSnapshot().noXvfb).toBe('apt');
    session.open();
    await settle();
    expect(session.getSnapshot().noXvfb).toBeNull();
  });

  it('carries it while the page is live', async () => {
    const { watch, session, settle } = harness([{ state: 'running', url: 'https://view.example.com/b/tok', no_xvfb: 'dnf' }]);
    watch();
    await settle();
    expect(session.getSnapshot().noXvfb).toBe('dnf');
  });

  it('never starts a browser unless told to', async () => {
    const { watch, session, ask, settle } = harness([{ state: 'idle' }]);
    watch();
    await settle();
    expect(ask).toHaveBeenLastCalledWith('look');
    session.open();
    await settle();
    expect(ask).toHaveBeenLastCalledWith('start');
  });

  it('asks for Chrome only when told to, and only looks while it installs', async () => {
    const { watch, session, ask, settle } = harness([{ state: 'no_chrome' }, { state: 'installing' }, { state: 'installing' }]);
    watch();
    await settle();
    session.getChrome();
    await settle();
    expect(ask).toHaveBeenLastCalledWith('chrome');
    nextTimer();
    await settle();
    expect(ask.mock.calls.map(([want]) => want)).toEqual(['look', 'chrome', 'look']);
  });

  it('opens the browser once the Chrome the person asked for is in', async () => {
    const { watch, session, ask, settle } = harness([
      { state: 'no_chrome' }, { state: 'installing' }, { state: 'installing' }, { state: 'idle' }, running(),
    ]);
    watch();
    await settle();
    session.getChrome();
    await settle();
    nextTimer();
    await settle();
    nextTimer();
    await settle();
    expect(ask.mock.calls.map(([want]) => want)).toEqual(['look', 'chrome', 'look', 'look', 'start']);
    expect(session.getSnapshot().phase).toBe('connecting');
  });

  it('opens the browser after a setup its open found under way, and only for who asked', async () => {
    const asked = harness([{ state: 'idle' }, { state: 'installing' }, { state: 'idle' }, running()]);
    asked.watch();
    await asked.settle();
    asked.session.open();
    await asked.settle();
    nextTimer();
    await asked.settle();
    expect(asked.ask.mock.calls.map(([want]) => want)).toEqual(['look', 'start', 'look', 'start']);

    const watcher = harness([{ state: 'installing' }, { state: 'idle' }]);
    watcher.watch();
    await watcher.settle();
    nextTimer();
    await watcher.settle();
    expect(watcher.ask.mock.calls.map(([want]) => want)).toEqual(['look', 'look']);
    expect(watcher.session.getSnapshot().phase).toBe('idle');
  });

  it('wakes only a view that is not showing the browser when the agent is seen using it', async () => {
    const { watch, session, sockets, ask, settle } = harness([running(), running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.poke();
    expect(ask).toHaveBeenCalledTimes(1);
  });

  it('looks again while the agent has just used the browser and it is not up yet', async () => {
    const { watch, session, sockets, phases, ask, settle } = harness([{ state: 'idle' }, { state: 'idle' }, running()]);
    session.poke();
    watch();
    await settle();
    expect(phases.at(-1)).toBe('idle');
    nextTimer();
    await settle();
    expect(ask).toHaveBeenCalledTimes(2);
    // A look of its own says nothing new, so the card stays put meanwhile.
    expect(phases).not.toContain('checking');
    nextTimer();
    await settle();
    expect(ask).toHaveBeenCalledTimes(3);
    expect(sockets).toHaveLength(1);
    expect(phases.at(-1)).toBe('connecting');
  });

  it('stops looking again a little after the agent used the browser', async () => {
    const { watch, session, ask, settle } = harness([]);
    watch();
    await settle();
    session.poke();
    await settle();
    for (let i = 0; i < 10 && vi.getTimerCount() > 0; i += 1) {
      nextTimer();
      await settle();
    }
    expect(vi.getTimerCount()).toBe(0);
    // The poke's own look, then a few more inside the window.
    expect(ask.mock.calls.length).toBeGreaterThan(2);
    expect(ask.mock.calls.length).toBeLessThanOrEqual(2 + 15000 / 4000 + 1);
  });

  it('does not look again on a closed answer the agent had nothing to do with', async () => {
    const { watch, ask, settle } = harness([]);
    watch();
    await settle();
    expect(vi.getTimerCount()).toBe(0);
    expect(ask).toHaveBeenCalledTimes(1);
  });

  it('stops looking again once the tab is out of view, or on any other answer', async () => {
    const stopped = harness([{ state: 'idle' }, { state: 'stopped' }]);
    stopped.watch();
    await stopped.settle();
    stopped.session.poke();
    await stopped.settle();
    expect(vi.getTimerCount()).toBe(0);
    expect(stopped.phases.at(-1)).toBe('stopped');

    const hidden = harness([]);
    const stop = hidden.watch();
    await hidden.settle();
    hidden.session.poke();
    await hidden.settle();
    expect(vi.getTimerCount()).toBe(1);
    stop();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('starts each watch from checking with no frame, keeping the page it last saw', async () => {
    const { session, watch, sockets, settle } = harness([running(), running()]);
    const stop = watch();
    await settle();
    sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://a.example' }] }) });
    sockets[0].onmessage?.(frame());
    stop();
    watch();
    expect(session.getSnapshot()).toEqual({
      phase: 'checking', pageUrl: 'https://a.example', pageLoading: false, tabs: [], closedForRoom: null, pending: [], openedTab: null, control: 'none', frame: null, agent: null, visiting: null,
      native: null, noXvfb: null,
    });
  });

  it('closes its socket and answers nothing further once disposed', async () => {
    const { watch, session, sockets, ask, settle } = harness([running()]);
    const stop = watch();
    await settle();
    stop();
    expect(sockets[0].closed).toBe(true);
    session.retry();
    expect(ask).toHaveBeenCalledTimes(1);
  });
});

describe('a view on the computer itself', () => {
  const LOCAL = 'http://127.0.0.1:22097/b/tok';
  const both = (): BrowserViewAnswer => ({ state: 'running', url: 'https://view.example.com/b/tok', local_url: LOCAL });
  const watchOn = (h: ReturnType<typeof harness>, local: boolean) =>
    h.session.watch({ ask: h.ask, control: h.control, fit: h.fit, close: h.close, navigate: h.navigate, local, computer: 'computer-1' });

  it('opens the stream on the loopback, past the server', async () => {
    const h = harness([both()]);
    watchOn(h, true);
    await h.settle();
    expect(h.sockets[0].url).toBe(streamSocketUrl(LOCAL, STREAM_FPS.local));
    h.sockets[0].onmessage?.(frame());
    expect(h.phases.at(-1)).toBe('live');
  });

  it('goes through the server at once when the loopback never comes up, for the rest of the watch', async () => {
    const h = harness([both(), both()]);
    watchOn(h, true);
    await h.settle();
    h.sockets[0].onclose?.({ code: 1006 });
    expect(h.sockets[1].url).toBe(streamSocketUrl('https://view.example.com/b/tok', STREAM_FPS.remote));
    h.sockets[1].onmessage?.(frame());
    expect(h.phases.at(-1)).toBe('live');
    // A revoked stream asks the server again, and that answer's loopback is not tried.
    h.sockets[1].onclose?.({ code: 1008 });
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(h.sockets).toHaveLength(3);
    expect(h.sockets.at(-1)?.url).toBe(streamSocketUrl('https://view.example.com/b/tok', STREAM_FPS.remote));
  });

  it('keeps the loopback once it came up, so a drop redials it', async () => {
    const h = harness([both()]);
    watchOn(h, true);
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    h.sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    expect(h.sockets[1].url).toBe(streamSocketUrl(LOCAL, STREAM_FPS.local));
  });

  it('redials the loopback after it went live, never the server, on a later drop', async () => {
    const h = harness([both()]);
    watchOn(h, true);
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    h.sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    // The redial never comes up, and still does not fall back.
    h.sockets[1].onclose?.({ code: 1006 });
    expect(h.sockets).toHaveLength(2);
    nextTimer();
    expect(h.sockets[2].url).toBe(streamSocketUrl(LOCAL, STREAM_FPS.local));
    expect(h.sockets.some((s) => s.url === streamSocketUrl('https://view.example.com/b/tok', STREAM_FPS.remote))).toBe(false);
  });

  it('never dials a loopback from anywhere else', async () => {
    const h = harness([both()]);
    watchOn(h, false);
    await h.settle();
    expect(h.sockets[0].url).toBe(streamSocketUrl('https://view.example.com/b/tok'));
  });
});

function videoChunk(key: boolean, timestampUs = 1000, bytes: number[] = [0, 0, 0, 1, 0x65]) {
  const data = new ArrayBuffer(9 + bytes.length);
  const view = new DataView(data);
  view.setUint8(0, key ? 1 : 0);
  view.setBigUint64(1, BigInt(timestampUs));
  new Uint8Array(data, 9).set(bytes);
  return { data };
}

const videoMeta = (width = 1280, height = 800) => ({ type: 'video', codec: VIDEO_CODEC, width, height, pageWidth: width });

describe('the page as video', () => {
  const VIEW = 'https://view.example.com/b/tok?signed=1';
  const VIDEO = 'https://view.example.com/b/tok/video?signed=1';
  const withVideo = (): BrowserViewAnswer => ({ state: 'running', url: VIEW, video_url: VIDEO });
  const JPEG_SOCKET = streamSocketUrl(VIEW);
  const VIDEO_SOCKET = videoSocketUrl(VIDEO);

  let decoders: FakeDecoder[] = [];

  class FakeDecoder {
    static isConfigSupported = async (config: VideoDecoderConfig) => ({ supported: true, config });
    state: CodecState = 'unconfigured';
    configs: VideoDecoderConfig[] = [];
    chunks: FakeChunk[] = [];
    resets = 0;
    constructor(readonly init: VideoDecoderInit) { decoders.push(this); }
    configure(config: VideoDecoderConfig) { this.configs.push(config); this.state = 'configured'; }
    decode(chunk: FakeChunk) { this.chunks.push(chunk); }
    reset() { this.resets += 1; this.state = 'unconfigured'; }
    close() { this.state = 'closed'; }
  }

  class FakeChunk {
    constructor(readonly init: EncodedVideoChunkInit) {}
    get type() { return this.init.type; }
  }

  const picture = (width = 1280, height = 800) => ({ displayWidth: width, displayHeight: height, close: vi.fn() });
  /** The decoder gives back a picture, as it does once a chunk decodes. */
  const output = (decoder: FakeDecoder, frame = picture()) => {
    decoder.init.output(frame as unknown as VideoFrame);
    return frame;
  };

  beforeEach(() => {
    decoders = [];
    vi.stubGlobal('VideoDecoder', FakeDecoder);
    vi.stubGlobal('EncodedVideoChunk', FakeChunk);
  });

  /** A watch on an answer offering video, with its first encoding named and keyframe drawn. */
  async function playing() {
    const h = harness([withVideo(), withVideo()]);
    const stop = h.watch();
    await h.settle();
    await h.settle();
    const socket = h.sockets[0];
    socket.onmessage?.({ data: JSON.stringify(videoMeta()) });
    socket.onmessage?.(videoChunk(true));
    const decoder = decoders[0];
    const frame = output(decoder);
    return { ...h, stop, socket, decoder, frame };
  }

  it('dials the video stream where the answer offers it and this page decodes it', async () => {
    const { sockets, socket, decoder, frame, phases, session } = await playing();
    expect(sockets).toHaveLength(1);
    expect(socket.url).toBe(VIDEO_SOCKET);
    expect(socket.binaryType).toBe('arraybuffer');
    expect(decoder.configs).toEqual([{ codec: VIDEO_CODEC, codedWidth: 1280, codedHeight: 800, optimizeForLatency: true }]);
    expect(decoder.chunks.map((chunk) => chunk.type)).toEqual(['key']);
    expect(phases.at(-1)).toBe('live');
    expect(session.getSnapshot().frame).toEqual({ width: 1280, height: 800, pageWidth: 1280 });
    expect(frame.close).toHaveBeenCalled();
    // A video stream is never acked.
    expect(socket.sent).toEqual([]);
  });

  it('keeps the frame geometry the same object while the pictures are the same size', async () => {
    const { session, decoder } = await playing();
    const shown = session.getSnapshot().frame;
    output(decoder);
    expect(session.getSnapshot().frame).toBe(shown);
  });

  it('drops deltas after each new encoding until its keyframe', async () => {
    const { socket, decoder } = await playing();
    socket.onmessage?.({ data: JSON.stringify(videoMeta(960, 600)) });
    socket.onmessage?.(videoChunk(false));
    socket.onmessage?.(videoChunk(true));
    socket.onmessage?.(videoChunk(false));
    expect(decoder.resets).toBe(1);
    expect(decoder.configs.at(-1)).toEqual(expect.objectContaining({ codedWidth: 960, codedHeight: 600 }));
    expect(decoder.chunks.map((chunk) => chunk.type)).toEqual(['key', 'key', 'delta']);
  });

  it('shows the frames for the rest of the watch when the stream says video is unavailable', async () => {
    const h = harness([withVideo()]);
    h.watch();
    await h.settle();
    await h.settle();
    h.sockets[0].onmessage?.({ data: JSON.stringify({ type: 'unavailable' }) });
    expect(h.sockets[0].closed).toBe(true);
    expect(h.sockets[1].url).toBe(JPEG_SOCKET);
    h.sockets[1].onmessage?.(frame());
    expect(h.phases.at(-1)).toBe('live');
    // A later drop redials the frames, not video.
    h.sockets[1].onclose?.({ code: 1006 });
    nextTimer();
    expect(h.sockets[2].url).toBe(JPEG_SOCKET);
    expect(h.ask).toHaveBeenCalledTimes(1);
  });

  it('shows the frames when the video stream closes before it came up, and tries video again on the next watch', async () => {
    const h = harness([withVideo(), withVideo()]);
    const stop = h.watch();
    await h.settle();
    await h.settle();
    h.sockets[0].onclose?.({ code: 1006 });
    expect(h.sockets[1].url).toBe(JPEG_SOCKET);
    expect(h.ask).toHaveBeenCalledTimes(1);
    stop();
    h.watch();
    await h.settle();
    expect(h.sockets[2].url).toBe(VIDEO_SOCKET);
  });

  it('shows the frames when the video names its page and never draws it', async () => {
    // The bridge names the page as a viewer joins, before it has a tab it can read.
    const h = harness([withVideo()]);
    h.watch();
    await h.settle();
    await h.settle();
    h.sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    nextTimer();
    expect(h.sockets[0].closed).toBe(true);
    h.sockets[0].onclose?.({ code: 1006 });
    expect(h.sockets[1].url).toBe(JPEG_SOCKET);
    expect(h.ask).toHaveBeenCalledTimes(1);
  });

  it('shows the frames when the decoder fails, even once the stream came up', async () => {
    const { sockets, socket, decoder, phases } = await playing();
    expect(phases.at(-1)).toBe('live');
    decoder.init.error(new DOMException('bad stream'));
    expect(socket.closed).toBe(true);
    expect(decoder.state).toBe('closed');
    expect(sockets[1].url).toBe(JPEG_SOCKET);
  });

  it('redials video, not the frames, when a video stream that came up drops', async () => {
    const { sockets, socket } = await playing();
    socket.onclose?.({ code: 1006 });
    expect(sockets).toHaveLength(1);
    nextTimer();
    await Promise.resolve();
    expect(sockets[1].url).toBe(VIDEO_SOCKET);
  });

  it('drops a video stream whose beats stop, and dials video again', async () => {
    // A link that dies with no close leaves its last picture standing as live.
    const { sockets, socket } = await playing();
    vi.advanceTimersByTime(VIDEO_BEAT_MS * 2);
    socket.onmessage?.({ data: JSON.stringify({ type: 'beat' }) });
    vi.advanceTimersByTime(VIDEO_BEAT_MS * 2);
    expect(socket.closed).toBe(false);
    vi.advanceTimersByTime(VIDEO_BEAT_MS * 2);
    expect(socket.closed).toBe(true);
    nextTimer();
    await Promise.resolve();
    expect(sockets[1].url).toBe(VIDEO_SOCKET);
  });

  it('shows the frames when a redialed video stream names its page and never draws it', async () => {
    const { sockets, socket, ask } = await playing();
    socket.onclose?.({ code: 1006 });
    nextTimer();
    await Promise.resolve();
    expect(sockets[1].url).toBe(VIDEO_SOCKET);
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    vi.advanceTimersByTime(14_999);
    expect(sockets).toHaveLength(2);
    vi.advanceTimersByTime(1);
    expect(sockets[1].closed).toBe(true);
    expect(sockets[2].url).toBe(JPEG_SOCKET);
    expect(ask).toHaveBeenCalledTimes(1);
  });

  it('keeps a redialed video stream from showing as live until it draws, though it names the page', async () => {
    const { sockets, socket, decoder, phases, session } = await playing();
    socket.onclose?.({ code: 1006 });
    nextTimer();
    await Promise.resolve();
    expect(phases.at(-1)).toBe('reconnecting');
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/next' }] }) });
    expect(session.getSnapshot().pageUrl).toBe('https://example.org/next');
    expect(phases.at(-1)).toBe('reconnecting');
    sockets[1].onmessage?.({ data: JSON.stringify(videoMeta()) });
    sockets[1].onmessage?.(videoChunk(true));
    output(decoders.at(-1) ?? decoder);
    expect(phases.at(-1)).toBe('live');
  });

  it('asks for a keyframe when the decoder takes chunks and draws nothing, and gives video up on a second stall', async () => {
    const { sockets, socket, decoder } = await playing();
    socket.onmessage?.(videoChunk(false));
    vi.advanceTimersByTime(1000);
    socket.onmessage?.(videoChunk(false));
    expect(socket.sent).toEqual([]);
    vi.advanceTimersByTime(1100);
    socket.onmessage?.(videoChunk(false));
    expect(socket.sent).toEqual([KEYFRAME_REQUEST]);
    expect(decoder.resets).toBe(1);
    // Deltas wait for the keyframe asked for.
    const decoded = decoder.chunks.length;
    socket.onmessage?.(videoChunk(false));
    expect(decoder.chunks).toHaveLength(decoded);
    socket.onmessage?.(videoChunk(true));
    expect(decoder.chunks).toHaveLength(decoded + 1);
    vi.advanceTimersByTime(2100);
    socket.onmessage?.(videoChunk(false));
    expect(socket.closed).toBe(true);
    expect(sockets[1].url).toBe(JPEG_SOCKET);
  });

  it('does not count a picture drawn as a stall', async () => {
    const { socket, decoder } = await playing();
    for (let i = 0; i < 5; i += 1) {
      socket.onmessage?.(videoChunk(false));
      output(decoder);
      vi.advanceTimersByTime(1500);
    }
    expect(socket.sent).toEqual([]);
  });

  it('only closes a picture decoded for a socket that is no longer current', async () => {
    const { sockets, socket, decoder, session } = await playing();
    const shown = session.getSnapshot().frame;
    socket.onclose?.({ code: 1006 });
    const late = output(decoder, picture(640, 400));
    expect(late.close).toHaveBeenCalled();
    expect(session.getSnapshot().frame).toBe(shown);
    expect(sockets).toHaveLength(1);
  });

  it('sends the person\'s input on the video stream once it has drawn', async () => {
    const { session, socket, settle } = await playing();
    session.takeControl();
    await settle();
    session.input({ kind: 'mouse', event: 'down', x: 1, y: 2, button: 'left', modifiers: NO_MODIFIERS });
    session.input({ kind: 'text', text: 'hi' });
    expect(socket.sent.map((wire) => JSON.parse(wire))).toEqual([
      expect.objectContaining({ type: 'input_mouse', eventType: 'mousePressed' }),
      expect.objectContaining({ type: 'input_keyboard', eventType: 'char', text: 'h' }),
      expect.objectContaining({ type: 'input_keyboard', eventType: 'char', text: 'i' }),
    ]);
  });

  it('dials the frames on a page that cannot decode the video', async () => {
    vi.stubGlobal('VideoDecoder', class extends FakeDecoder {
      static override isConfigSupported = async (config: VideoDecoderConfig) => ({ supported: false, config });
    });
    const h = harness([withVideo()]);
    h.watch();
    await h.settle();
    await h.settle();
    expect(h.sockets.map((socket) => socket.url)).toEqual([JPEG_SOCKET]);
  });

  it('dials the frames where there is no decoder at all', async () => {
    vi.stubGlobal('VideoDecoder', undefined);
    const h = harness([withVideo()]);
    h.watch();
    await h.settle();
    expect(h.sockets.map((socket) => socket.url)).toEqual([JPEG_SOCKET]);
  });
});

describe('streamSocketUrl', () => {
  it('keeps a signed query and asks for paced frames', () => {
    const url = new URL(streamSocketUrl('https://view.example.com/b/tok?signed=1'));
    expect(url.protocol).toBe('wss:');
    expect(url.pathname).toBe('/b/tok');
    expect(url.searchParams.get('signed')).toBe('1');
    expect(url.searchParams.get('pacing')).toBe('ack');
    expect(url.searchParams.get('maxFps')).toBe(String(STREAM_FPS.remote));
  });
});

describe('control of the page', () => {
  const click = { kind: 'mouse', event: 'down', x: 1, y: 2, button: 'left', modifiers: NO_MODIFIERS } as const;

  async function live() {
    const h = harness([running()]);
    const stop = h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    h.sockets[0].sent.length = 0;
    return { ...h, stop };
  }

  it('sends nothing of the reader to the page until they take control', async () => {
    const { session, sockets, controls, control, settle } = await live();
    session.input(click);
    expect(sockets[0].sent).toHaveLength(0);

    session.takeControl();
    expect(controls.at(-1)).toBe('taking');
    session.input(click);
    expect(sockets[0].sent).toHaveLength(0);
    await settle();
    expect(control).toHaveBeenLastCalledWith(session.holder, 'take');
    expect(controls.at(-1)).toBe('held');
    session.input(click);
    expect(sockets[0].sent).toHaveLength(1);
  });

  it('takes the page somewhere only for the person holding it, as its holder', async () => {
    const { session, navigate, settle } = await live();
    await expect(session.navigate({ action: 'open', url: 'example.com' })).resolves.toBe('not_held');
    expect(navigate).not.toHaveBeenCalled();

    session.takeControl();
    await settle();
    await expect(session.navigate({ action: 'open', url: 'example.com' })).resolves.toBeNull();
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'open', url: 'example.com' });
    await session.navigate({ action: 'back' });
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'back' });
  });

  it('shows a navigation as on its way until the machine answers, and a tab switch until the stream shows it', async () => {
    const { session, sockets, navigate, settle } = await live();
    session.takeControl();
    await settle();
    const tabs = (active: string) => sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [
      { targetId: 'A', url: 'https://a.example', active: active === 'A' },
      { targetId: 'B', url: 'https://b.example', active: active === 'B' },
    ] }) });
    tabs('A');

    let answer: (refusal: null) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { answer = resolve; }));
    const back = session.navigate({ action: 'back' });
    await settle();
    expect(session.getSnapshot().pending).toEqual([{ action: 'back' }]);
    answer(null);
    await back;
    expect(session.getSnapshot().pending).toEqual([]);

    // The machine answers a switch before the stream lists the tab shown.
    let switched = false;
    const show = session.navigate({ action: 'show_tab', tab: 'B' }).then(() => { switched = true; });
    await settle();
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'show_tab', tab: 'B' });
    expect(switched).toBe(false);
    expect(session.getSnapshot().pending).toEqual([{ action: 'show_tab', tab: 'B' }]);
    tabs('B');
    await show;
    expect(session.getSnapshot().pending).toEqual([]);
  });

  it('retires a switch the next one overtook, which never sees its tab shown', async () => {
    const { session, sockets, settle } = await live();
    session.takeControl();
    await settle();
    const tabs = (active: string) => sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: ['A', 'B', 'C'].map((id) => (
      { targetId: id, url: `https://${id.toLowerCase()}.example`, active: active === id })) }) });
    tabs('A');
    let first = false;
    void session.navigate({ action: 'show_tab', tab: 'B' }).then(() => { first = true; });
    const second = session.navigate({ action: 'show_tab', tab: 'C' });
    await settle();
    // B was asked first, C landed first; B would wait out its whole wait.
    tabs('C');
    await second;
    expect(first).toBe(false);
    expect(session.getSnapshot().pending).toEqual([]);
  });

  it('takes the page on the way to a tab the person switches to or closes', async () => {
    const { session, navigate, control, controls, settle } = await live();
    const closing = session.actOnTab({ action: 'close_tab', tab: 'B' });
    // Shown as on its way from the click, before the hold comes back.
    expect(session.getSnapshot().pending).toEqual([{ action: 'close_tab', tab: 'B' }]);
    await settle();
    await closing;
    expect(control).toHaveBeenLastCalledWith(session.holder, 'take');
    expect(controls.at(-1)).toBe('held');
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'close_tab', tab: 'B' });
    expect(session.getSnapshot().pending).toEqual([]);
  });

  it('opens a tab for the person, taking the page on the way, and names it once it shows', async () => {
    const { session, navigate, control, sockets, settle } = await live();
    const tabs = (list: { targetId: string; url: string; active: boolean }[]) =>
      sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: list }) });
    tabs([{ targetId: 'A', url: 'https://a.example', active: true }]);
    navigate.mockResolvedValueOnce({ tab: 'N' });
    let opened = false;
    const opening = session.openTab().then((refusal) => { opened = true; return refusal; });
    expect(session.getSnapshot().pending).toEqual([{ action: 'new_tab' }]);
    await settle();
    expect(control).toHaveBeenLastCalledWith(session.holder, 'take');
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'new_tab' });
    // Answered before the stream shows the tab, which it waits for: another
    // blank tab coming to the front is not it.
    tabs([{ targetId: 'A', url: 'https://a.example', active: false }, { targetId: 'B', url: 'about:blank', active: true }]);
    await settle();
    expect(opened).toBe(false);
    expect(session.getSnapshot().openedTab).toBeNull();
    tabs([{ targetId: 'A', url: 'https://a.example', active: false }, { targetId: 'N', url: 'about:blank', active: true }]);
    await expect(opening).resolves.toBeNull();
    expect(session.getSnapshot()).toMatchObject({ pending: [], openedTab: 'N' });
    // Its start page took the keys.
    session.startPageFocused();
    expect(session.getSnapshot().openedTab).toBeNull();
  });

  it('opens one tab for a key pressed twice, and none with no browser live', async () => {
    const { session, navigate, sockets, settle } = await live();
    navigate.mockResolvedValueOnce({ tab: 'N' });
    const first = session.openTab();
    await expect(session.openTab()).resolves.toBeNull();
    await settle();
    sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ targetId: 'N', url: 'about:blank', active: true }] }) });
    await first;
    expect(navigate.mock.calls.map(([, n]) => n)).toEqual([{ action: 'new_tab' }]);
    sockets[0].onclose?.({ code: 1006 });
    await expect(session.openTab()).resolves.toBeNull();
    expect(navigate).toHaveBeenCalledTimes(1);
  });

  it('forgets the tab the person opened once another shows, or the computer named none', async () => {
    const { session, navigate, sockets, settle } = await live();
    const tabs = (list: { targetId: string; url: string; active: boolean }[]) =>
      sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: list }) });
    navigate.mockResolvedValueOnce({ tab: 'N' });
    const opening = session.openTab();
    await settle();
    tabs([{ targetId: 'A', url: 'https://a.example', active: false }, { targetId: 'N', url: 'about:blank', active: true }]);
    await opening;
    expect(session.getSnapshot().openedTab).toBe('N');
    tabs([{ targetId: 'A', url: 'https://a.example', active: true }, { targetId: 'N', url: 'about:blank', active: false }]);
    expect(session.getSnapshot().openedTab).toBeNull();
    // A computer that names no tab answers at once, with none to name.
    await expect(session.openTab()).resolves.toBeNull();
    expect(session.getSnapshot()).toMatchObject({ pending: [], openedTab: null });
  });

  it('names no tab for one that did not open', async () => {
    const { session, navigate, settle } = await live();
    navigate.mockResolvedValueOnce('failed');
    const refused = session.openTab();
    await settle();
    await expect(refused).resolves.toBe('failed');
    expect(session.getSnapshot().openedTab).toBeNull();
  });

  it('leaves the tabs as they are when the page could not be taken', async () => {
    const { session, navigate, control, settle } = await live();
    control.mockResolvedValueOnce(false);
    const switching = session.actOnTab({ action: 'show_tab', tab: 'B' });
    await settle();
    await expect(switching).resolves.toBe('failed');
    expect(navigate).not.toHaveBeenCalled();
    expect(session.getSnapshot().pending).toEqual([]);
  });

  it('lets go of a hold the machine says has lapsed', async () => {
    const { session, navigate, controls, settle } = await live();
    session.takeControl();
    await settle();
    navigate.mockResolvedValueOnce('not_held');
    await expect(session.navigate({ action: 'forward' })).resolves.toBe('not_held');
    expect(controls.at(-1)).toBe('none');
  });

  it('sends one navigation at a time, so they land on the machine in the order made', async () => {
    const { session, navigate, settle } = await live();
    session.takeControl();
    await settle();
    let finishFirst: (refusal: null) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { finishFirst = resolve; }));
    const first = session.navigate({ action: 'open', url: 'a.example.com' });
    const second = session.navigate({ action: 'back' });
    await settle();
    expect(navigate).toHaveBeenCalledTimes(1);

    finishFirst(null);
    await Promise.all([first, second]);
    expect(navigate.mock.calls.map(([, n]) => n)).toEqual([
      { action: 'open', url: 'a.example.com' },
      { action: 'back' },
    ]);
  });

  it('hands the hold back once the view gives up, so it does not keep the agent out', async () => {
    const { session, sockets, ask, actions, controls, settle } = await live();
    session.takeControl();
    await settle();
    ask.mockRejectedValueOnce(new Error('offline'));
    sockets[0].onclose?.({ code: 1008 });
    await settle();
    expect(session.getSnapshot().phase).toBe('failed');
    expect(controls.at(-1)).toBe('none');
    expect(actions().at(-1)).toBe('release');
  });

  it('takes again only once its own hand-back has landed, which would otherwise end the new hold', async () => {
    const { session, control, actions, settle } = await live();
    session.takeControl();
    await settle();
    let released: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { released = resolve; }));
    session.releaseControl();
    session.takeControl();
    await settle();
    expect(actions()).toEqual(['take', 'release']);
    released(false);
    await settle();
    expect(actions()).toEqual(['take', 'release', 'take']);
    expect(session.getSnapshot().control).toBe('held');
  });

  it('sends no take that was waiting out a hand-back once its watch has ended', async () => {
    const { session, control, actions, settle, stop } = await live();
    session.takeControl();
    await settle();
    let released: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { released = resolve; }));
    session.releaseControl();
    session.takeControl();
    stop();
    released(false);
    await settle();
    expect(actions().filter((action) => action === 'take')).toHaveLength(1);
    expect(session.getSnapshot().control).toBe('none');
  });

  it('lets a take\'s reply touch only that take, never a newer one', async () => {
    const { session, control, controls, settle } = await live();
    let failFirst: (error: Error) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((_, reject) => { failFirst = reject; }));
    session.takeControl();
    await settle();
    session.releaseControl();
    await settle();
    let grantSecond: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { grantSecond = resolve; }));
    session.takeControl();
    await settle();
    failFirst(new Error('timed out'));
    await settle();
    expect(controls.at(-1)).toBe('taking');
    grantSecond(true);
    await settle();
    expect(controls.at(-1)).toBe('held');
  });

  it('sends nowhere a navigation that waited out a hold the person ended and took again', async () => {
    const { session, navigate, settle } = await live();
    session.takeControl();
    await settle();
    let finishReload: (refusal: null) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { finishReload = resolve; }));
    void session.navigate({ action: 'reload' });
    await settle();
    const back = session.navigate({ action: 'back' });
    session.releaseControl();
    session.takeControl();
    await settle();
    finishReload(null);
    await expect(back).resolves.toBe('not_held');
    expect(navigate.mock.calls.map(([, n]) => n)).toEqual([{ action: 'reload' }]);
    expect(session.getSnapshot().control).toBe('held');
  });

  it('leaves a hold taken again alone when an older navigation finds the last one lapsed', async () => {
    const { session, navigate, controls, settle } = await live();
    session.takeControl();
    await settle();
    let answer: (refusal: 'not_held') => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { answer = resolve; }));
    const going = session.navigate({ action: 'reload' });
    await settle();
    session.releaseControl();
    session.takeControl();
    await settle();
    expect(controls.at(-1)).toBe('held');

    answer('not_held');
    await expect(going).resolves.toBe('not_held');
    expect(controls.at(-1)).toBe('held');
  });

  it('stays watching when the hold is not granted', async () => {
    const { session, sockets, controls, control, settle } = await live();
    control.mockResolvedValueOnce(false);
    session.takeControl();
    await settle();
    expect(controls.at(-1)).toBe('none');
    session.input(click);
    expect(sockets[0].sent).toHaveLength(0);
  });

  it('renews its own hold, hands it back, and renews nothing after', async () => {
    const { session, control, actions, controls, settle } = await live();
    session.takeControl();
    await settle();
    nextTimer();
    await settle();
    session.releaseControl();
    expect(actions()).toEqual(['take', 'renew', 'release']);
    expect(controls.at(-1)).toBe('none');
    nextTimer();
    await settle();
    expect(actions()).toEqual(['take', 'renew', 'release']);
    expect(new Set(control.mock.calls.map(([holder]) => holder))).toEqual(new Set([session.holder]));
  });

  it('hands back a hold granted after its watch ended, but not one a newer take wants', async () => {
    const { session, control, settle, stop, watch, actions } = await live();
    let grant: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { grant = resolve; }));
    session.takeControl();
    stop();
    grant(true);
    await settle();
    // The take landed after the view let go: it is released, not left to keep the agent out.
    expect(actions()).toEqual(['take', 'release', 'release']);

    // A take still in flight when its watch ends and the next watch takes again:
    // the late grant is the same holder's, and the newer take wants the hold, so
    // nothing is released and the newer take holds.
    const stopSecond = watch();
    await settle();
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { grant = resolve; }));
    session.takeControl();
    await settle();
    stopSecond();
    watch();
    await settle();
    let grantNewer: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { grantNewer = resolve; }));
    session.takeControl();
    await settle();
    expect(actions().at(-1)).toBe('take');
    const sent = actions().length;
    grant(true);
    await settle();
    expect(actions()).toHaveLength(sent);
    grantNewer(true);
    await settle();
    expect(session.getSnapshot().control).toBe('held');
  });

  it('takes again only once every hand-back still going has landed', async () => {
    const { session, control, settle, stop, watch, actions } = await live();
    let grant: (held: boolean) => void = () => {};
    let landFirst: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { grant = resolve; }));
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { landFirst = resolve; }));
    session.takeControl();
    stop();
    // The late grant is handed back too, and that second hand-back lands first.
    grant(true);
    await settle();
    expect(actions()).toEqual(['take', 'release', 'release']);

    watch();
    await settle();
    session.takeControl();
    await settle();
    // The first hand-back, landing after a take, would end the hold it granted.
    expect(actions()).toEqual(['take', 'release', 'release']);
    landFirst(false);
    await settle();
    expect(actions()).toEqual(['take', 'release', 'release', 'take']);
    expect(session.getSnapshot().control).toBe('held');
  });

  it('lets a late renewal reply touch only the hold it renewed', async () => {
    const { session, control, controls, settle } = await live();
    session.takeControl();
    await settle();
    let reply: (held: boolean) => void = () => {};
    control.mockImplementationOnce(() => new Promise<boolean>((resolve) => { reply = resolve; }));
    nextTimer();
    await settle();
    // Handed back and taken again while that renewal is out.
    session.releaseControl();
    session.takeControl();
    await settle();
    expect(controls.at(-1)).toBe('held');
    reply(false);
    await settle();
    expect(controls.at(-1)).toBe('held');
    expect(vi.getTimerCount()).toBe(1);
  });

  it('names a holder of its own, the same for its whole life', async () => {
    const { session, control, settle, stop, watch } = await live();
    session.takeControl();
    await settle();
    stop();
    watch();
    await settle();
    session.takeControl();
    await settle();
    expect(control.mock.calls.map(([holder]) => holder)).toEqual([session.holder, session.holder, session.holder]);
    expect(new BrowserViewSession().holder).not.toBe(session.holder);
  });

  it('shows the hold as gone when a renewal finds it gone', async () => {
    const { session, control, controls, settle } = await live();
    session.takeControl();
    await settle();
    control.mockResolvedValueOnce(false);
    nextTimer();
    await settle();
    expect(controls.at(-1)).toBe('none');
  });

  it('hands back a hold nobody has used for two minutes, and input keeps it', async () => {
    const { session, actions, controls, settle } = await live();
    session.takeControl();
    await settle();
    for (let i = 0; i < 5; i += 1) {
      nextTimer();
      await settle();
    }
    session.input(click);
    for (let i = 0; i < 5; i += 1) {
      nextTimer();
      await settle();
    }
    expect(controls.at(-1)).toBe('held');
    nextTimer();
    await settle();
    expect(controls.at(-1)).toBe('none');
    expect(actions().at(-1)).toBe('release');
  });

  it('hands the machine the keys and button still down with the hand-back, and only those', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    const shift = { kind: 'key', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: { ...NO_MODIFIERS, shift: true } } as const;
    session.input({ ...shift, event: 'down' });
    session.input({ kind: 'key', event: 'down', key: 'a', code: 'KeyA', keyCode: 65, modifiers: NO_MODIFIERS });
    session.input({ kind: 'key', event: 'up', key: 'a', code: 'KeyA', keyCode: 65, modifiers: NO_MODIFIERS });
    session.input(click);
    session.input({ kind: 'mouse', event: 'move', x: 30, y: 40, button: 'left', modifiers: NO_MODIFIERS });
    sockets[0].sent.length = 0;

    session.releaseControl();
    // Not on the stream, where they could land after the hand-back's own request.
    expect(sockets[0].sent).toEqual([]);
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual([
      'release',
      [{ key: 'Shift' }, { button: 'left', x: 30, y: 40 }],
    ]);

    // Nothing is down any more, so a later hand-back carries nothing.
    session.takeControl();
    await settle();
    session.releaseControl();
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual(['release', []]);
    expect(sockets[0].sent).toEqual([]);
  });

  it('lets go on the stream of what is still down when the hold lapses', async () => {
    const { session, sockets, control, controls, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ kind: 'key', event: 'down', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: { ...NO_MODIFIERS, shift: true } });
    sockets[0].sent.length = 0;
    control.mockResolvedValueOnce(false);
    nextTimer();
    await settle();
    expect(controls.at(-1)).toBe('none');
    expect(sockets[0].sent.map((wire) => JSON.parse(wire))).toEqual([
      expect.objectContaining({ type: 'input_keyboard', eventType: 'keyUp', key: 'Shift' }),
    ]);
  });

  it('sends a release made while the stream was down once the next connection speaks', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    const shift = { kind: 'key', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: NO_MODIFIERS } as const;
    session.input({ ...shift, event: 'down' });
    sockets[0].onclose?.({ code: 1006 });
    session.input({ ...shift, event: 'up' });
    // A press made meanwhile never reached the page, so nothing lets go of it.
    session.input({ kind: 'key', event: 'down', key: 'a', code: 'KeyA', keyCode: 65, modifiers: NO_MODIFIERS });

    nextTimer();
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    expect(sockets[1].sent.map((wire) => JSON.parse(wire)).filter((wire) => wire.type !== 'ack')).toEqual([
      expect.objectContaining({ type: 'input_keyboard', eventType: 'keyUp', key: 'Shift' }),
    ]);
    session.releaseControl();
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual(['release', []]);
  });

  it('asks again with what is still down when the hand-back goes unanswered', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ kind: 'key', event: 'down', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: NO_MODIFIERS });
    control.mockRejectedValue(new Error('503'));

    session.releaseControl();
    for (let i = 0; i < 3; i++) {
      await settle();
      nextTimer();
    }
    await settle();
    const handBacks = control.mock.calls.filter(([, action]) => action === 'release');
    expect(handBacks.map(([, , releases]) => releases)).toEqual(Array(3).fill([{ key: 'Shift' }]));

    // None answered, so the stream lets go once it next speaks.
    sockets[0].sent.length = 0;
    sockets[0].onmessage?.(frame(2));
    expect(sockets[0].sent.map((wire) => JSON.parse(wire)).filter((wire) => wire.type !== 'ack')).toEqual([
      expect.objectContaining({ type: 'input_keyboard', eventType: 'keyUp', key: 'Shift' }),
    ]);
  });

  it('asks again when the machine kept the hold because it could not let go', async () => {
    const { session, control, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ kind: 'key', event: 'down', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: NO_MODIFIERS });
    control.mockResolvedValueOnce(true);

    session.releaseControl();
    await settle();
    nextTimer();
    await settle();
    const handBacks = control.mock.calls.filter(([, action]) => action === 'release');
    expect(handBacks.map(([, , releases]) => releases)).toEqual([[{ key: 'Shift' }], [{ key: 'Shift' }]]);
    // Let go of this time, so nothing more is asked.
    nextTimer();
    await settle();
    expect(control.mock.calls.filter(([, action]) => action === 'release')).toHaveLength(2);
  });

  it('hands the machine the releases the stream could not deliver, with the hand-back', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ kind: 'key', event: 'down', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: { ...NO_MODIFIERS, shift: true } });
    session.input(click);
    sockets[0].onclose?.({ code: 1006 });
    session.releaseControl();
    // The page keeps the presses down until told, and no connection may follow.
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual([
      'release',
      [{ key: 'Shift' }, { button: 'left', x: 1, y: 2 }],
    ]);
    // So the next connection has nothing left to send.
    nextTimer();
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    expect(sockets[1].sent.map((wire) => JSON.parse(wire)).filter((wire) => wire.type !== 'ack')).toEqual([]);
  });

  it('sends the releases of a hold that lapsed while the stream was down once it speaks again', async () => {
    const { session, sockets, control, controls, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ kind: 'key', event: 'down', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: { ...NO_MODIFIERS, shift: true } });
    // Dropped, with its close still to come.
    sockets[0].readyState = 3;
    control.mockResolvedValueOnce(false);
    nextTimer();
    await settle();
    expect(controls.at(-1)).toBe('none');
    expect(control.mock.calls.map(([, action]) => action)).not.toContain('release');
    sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    const sent = () => sockets[1].sent.map((wire) => JSON.parse(wire)).filter((wire) => wire.type !== 'ack');
    expect(sent()).toEqual([expect.objectContaining({ type: 'input_keyboard', eventType: 'keyUp', key: 'Shift' })]);
    // Sent once.
    sockets[1].onmessage?.(frame(2));
    expect(sent()).toHaveLength(1);
  });

  it('lets go of every button the person still has down, each where it is', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    session.input({ ...click, button: 'left' });
    session.input({ ...click, button: 'right' });
    session.input({ ...click, event: 'up', button: 'left' });
    session.input({ kind: 'mouse', event: 'move', x: 30, y: 40, button: 'right', modifiers: NO_MODIFIERS });
    sockets[0].sent.length = 0;
    session.releaseControl();
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual(['release', [{ button: 'right', x: 30, y: 40 }]]);
  });

  it('points at the page only once the current connection has drawn it', async () => {
    const { session, sockets, settle } = await live();
    session.takeControl();
    await settle();
    session.input(click);
    // The stream drops and comes back on a page it has not drawn yet: the
    // frame on screen is the old page's.
    sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    sockets[1].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://example.org/' }] }) });
    expect(session.getSnapshot().phase).toBe('live');
    session.input({ ...click, x: 5, y: 5 });
    session.input({ kind: 'key', event: 'down', key: 'a', code: 'KeyA', keyCode: 65, modifiers: NO_MODIFIERS });
    session.input({ ...click, event: 'up' });
    const sent = () => sockets[1].sent.map((wire) => JSON.parse(wire)).filter((wire) => wire.type !== 'ack');
    expect(sent()).toEqual([
      expect.objectContaining({ type: 'input_keyboard', eventType: 'keyDown' }),
      expect.objectContaining({ type: 'input_mouse', eventType: 'mouseReleased' }),
    ]);
    sockets[1].onmessage?.(frame(2));
    sockets[1].sent.length = 0;
    session.input({ ...click, x: 5, y: 5 });
    expect(sent()).toEqual([expect.objectContaining({ type: 'input_mouse', eventType: 'mousePressed' })]);
  });

  it('lets go of the keys, and only the keys, when the person\'s typing goes elsewhere', async () => {
    const { session, sockets, control, settle } = await live();
    session.takeControl();
    await settle();
    const shift = { kind: 'key', key: 'Shift', code: 'ShiftLeft', keyCode: 16, modifiers: { ...NO_MODIFIERS, shift: true } } as const;
    session.input({ ...shift, event: 'down' });
    session.input(click);
    sockets[0].sent.length = 0;
    session.stream.releaseKeys();
    expect(sockets[0].sent.map((wire) => JSON.parse(wire))).toEqual([
      expect.objectContaining({ type: 'input_keyboard', eventType: 'keyUp', key: 'Shift' }),
    ]);
    expect(session.getSnapshot().control).toBe('held');
    session.releaseControl();
    expect(control.mock.calls.at(-1)?.slice(1)).toEqual(['release', [{ button: 'left', x: 1, y: 2 }]]);
  });

  it('hands the page back on leaving, so looking away never keeps the agent out', async () => {
    const { session, actions, settle, stop } = await live();
    session.takeControl();
    await settle();
    stop();
    expect(actions()).toEqual(['take', 'release']);
  });

  it('loses the hold when the browser goes', async () => {
    const { session, sockets, controls, settle } = await live();
    session.takeControl();
    await settle();
    for (let i = 0; i < 3; i += 1) {
      sockets[i].onclose?.({ code: 1006 });
      nextTimer();
    }
    sockets[3].onclose?.({ code: 1006 });
    await settle();
    expect(controls.at(-1)).toBe('none');
  });
});

describe('opening a link in the browser', () => {
  const URL = 'https://example.com/a';

  it('opens a closed browser, takes the page and goes there, as the person would', async () => {
    const { session, watch, sockets, ask, control, navigate, settle } = harness([{ state: 'idle' }, running()]);
    const visited = session.visit(URL);
    watch();
    await settle();
    expect(ask.mock.calls.map(([want]) => want)).toEqual(['look', 'start']);
    sockets[0].onmessage?.(frame());
    await settle();
    expect(control).toHaveBeenLastCalledWith(session.holder, 'take');
    expect(navigate).toHaveBeenCalledWith(session.holder, { action: 'open', url: URL });
    await expect(visited).resolves.toBeNull();
    expect(session.getSnapshot().control).toBe('held');
  });

  it('goes at once on a page the person already holds', async () => {
    const { session, watch, sockets, control, navigate, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    await expect(session.visit(URL)).resolves.toBeNull();
    expect(control).toHaveBeenCalledTimes(1);
    expect(navigate).toHaveBeenCalledWith(session.holder, { action: 'open', url: URL });
  });

  it('ends on the address asked for last, and only that visit speaks', async () => {
    const { session, watch, sockets, navigate, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    let finishFirst: (refusal: BrowserNavigateRefusal | null) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { finishFirst = resolve; }));
    const first = session.visit('https://a.example');
    await settle();
    const second = session.visit('https://b.example');
    await settle();
    // The second waits for the first's navigation rather than racing it.
    expect(navigate).toHaveBeenCalledTimes(1);
    finishFirst('failed');
    await expect(first).resolves.toBeNull();
    await expect(second).resolves.toBeNull();
    expect(navigate.mock.calls.map(([, n]) => n)).toEqual([
      { action: 'open', url: 'https://a.example' },
      { action: 'open', url: 'https://b.example' },
    ]);
  });

  it.each([
    ['came back empty', (control: ReturnType<typeof harness>['control']) => control.mockResolvedValue(false)],
    ['never came back', (control: ReturnType<typeof harness>['control']) => control.mockRejectedValue(new Error('timed out'))],
  ])('says the computer did not answer when the take %s, and goes nowhere', async (_, answer) => {
    // Every viewer gets a hold of its own: the server says false only for a
    // computer that is stopped or did not answer.
    const { session, watch, sockets, control, navigate, settle } = harness([running()]);
    answer(control);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    await expect(session.visit(URL)).resolves.toBe('no_answer');
    expect(control).toHaveBeenCalledTimes(1);
    expect(navigate).not.toHaveBeenCalled();
  });

  it('drops a visit asked for before the person handed the page back', async () => {
    const { session, watch, sockets, control, navigate, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    let reloaded: (refusal: BrowserNavigateRefusal | null) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { reloaded = resolve; }));
    void session.navigate({ action: 'reload' });
    const visited = session.visit(URL);
    await settle();
    session.releaseControl();
    reloaded(null);
    await expect(visited).resolves.toBeNull();
    expect(control.mock.calls.map(([, action]) => action)).toEqual(['take', 'release']);
    expect(navigate).toHaveBeenCalledTimes(1);
  });

  it('drops a visit still opening the browser when the person hands back before it takes the page', async () => {
    const { session, watch, sockets, ask, control, navigate, settle } = harness([{ state: 'idle' }, running()]);
    watch();
    await settle();
    const visited = session.visit(URL);
    await settle();
    expect(ask.mock.calls.map(([want]) => want)).toEqual(['look', 'start']);
    expect(session.getSnapshot().control).toBe('none');
    session.releaseControl();
    expect(session.getSnapshot().visiting).toBeNull();
    sockets[0].onmessage?.(frame());
    await settle();
    await expect(visited).resolves.toBeNull();
    expect(control).not.toHaveBeenCalled();
    expect(navigate).not.toHaveBeenCalled();
  });

  it('takes the page again for a visit when a navigation still out finds the hold lapsed', async () => {
    const { session, watch, sockets, control, navigate, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    let refuse: (refusal: BrowserNavigateRefusal) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { refuse = resolve; }));
    void session.navigate({ action: 'reload' });
    const visited = session.visit(URL);
    await settle();
    refuse('not_held');
    await expect(visited).resolves.toBeNull();
    expect(control.mock.calls.map(([, action]) => action)).toEqual(['take', 'take']);
    expect(navigate).toHaveBeenLastCalledWith(session.holder, { action: 'open', url: URL });
  });

  it('goes there on the next watch when the one it was on ends under the navigation', async () => {
    const { session, watch, sockets, navigate, settle } = harness([running(), running()]);
    const stop = watch();
    await settle();
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    let refuse: (refusal: BrowserNavigateRefusal) => void = () => {};
    navigate.mockImplementationOnce(() => new Promise((resolve) => { refuse = resolve; }));
    const visited = session.visit(URL);
    await settle();
    // The panel remounts: its hand-back reaches the machine before the navigation.
    stop();
    refuse('not_held');
    watch();
    await settle();
    sockets[1].onmessage?.(frame());
    await expect(visited).resolves.toBeNull();
    expect(navigate).toHaveBeenCalledTimes(2);
  });

  it('tries opening a browser once, and leaves the tab to say why it could not', async () => {
    const { session, watch, ask, navigate, settle } = harness([{ state: 'idle' }, { state: 'low_memory' }]);
    const visited = session.visit(URL);
    watch();
    await settle();
    await expect(visited).resolves.toBe('not_running');
    expect(ask).toHaveBeenCalledTimes(2);
    expect(navigate).not.toHaveBeenCalled();
  });

  it('goes on through a watch that ends and another that starts, as a panel opening for it does', async () => {
    const { session, watch, sockets, navigate, settle } = harness([running(), running()]);
    const visited = session.visit(URL);
    watch()();
    watch();
    await settle();
    sockets.at(-1)?.onmessage?.(frame());
    await settle();
    await expect(visited).resolves.toBeNull();
    expect(navigate).toHaveBeenCalledWith(session.holder, { action: 'open', url: URL });
  });

  it('is dropped once nothing has watched for a while', async () => {
    const { session, watch, ask, navigate, settle } = harness([]);
    ask.mockImplementation(() => new Promise(() => {}));
    const visited = session.visit(URL);
    const stop = watch();
    await settle();
    stop();
    await settle();
    vi.advanceTimersByTime(10000);
    await expect(visited).resolves.toBeNull();
    expect(navigate).not.toHaveBeenCalled();
  });

  it('waits for the first watch, as a visit made before the panel opens does', async () => {
    const { session, watch, sockets, navigate, settle } = harness([running()]);
    const visited = session.visit(URL);
    vi.advanceTimersByTime(9000);
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    await settle();
    await expect(visited).resolves.toBeNull();
    expect(navigate).toHaveBeenCalledWith(session.holder, { action: 'open', url: URL });
  });

  it('drops a visit a newer one replaced, which alone goes', async () => {
    const { session, watch, sockets, navigate, settle } = harness([running()]);
    const first = session.visit('https://first.example');
    const second = session.visit(URL);
    await expect(first).resolves.toBeNull();
    watch();
    await settle();
    sockets[0].onmessage?.(frame());
    await settle();
    await expect(second).resolves.toBeNull();
    expect(navigate.mock.calls).toEqual([[session.holder, { action: 'open', url: URL }]]);
  });
});

describe('one notice per change', () => {
  it('tells its listeners once when an answer changes several things at once', async () => {
    const { session, watch, sockets, ask, settle } = harness([running()]);
    watch();
    await settle();
    sockets[0].onmessage?.({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'https://a.example' }] }) });
    sockets[0].onmessage?.(frame());
    session.takeControl();
    await settle();
    expect(session.getSnapshot()).toMatchObject({ phase: 'live', control: 'held', pageUrl: 'https://a.example' });
    const seen: unknown[] = [];
    session.subscribe(() => seen.push(session.getSnapshot()));
    // Revoked, and the server says the browser closed: phase, page, frame and hold go together.
    ask.mockResolvedValueOnce({ state: 'stopped' });
    sockets[0].onclose?.({ code: 1008 });
    await settle();
    expect(seen.at(-1)).toEqual({
      phase: 'stopped', pageUrl: null, pageLoading: false, tabs: [], closedForRoom: null, pending: [], openedTab: null, control: 'none', frame: null, agent: null, visiting: null,
      native: null, noXvfb: null,
    });
    expect(seen).toHaveLength(2);
    expect(seen[0]).toMatchObject({ phase: 'reconnecting', control: 'held' });
  });

  it('goes live on the first frame in one notice, with the frame', async () => {
    const { session, watch, sockets, settle } = harness([running()]);
    watch();
    await settle();
    const seen: unknown[] = [];
    session.subscribe(() => seen.push(session.getSnapshot()));
    sockets[0].onmessage?.(frame());
    expect(seen).toEqual([expect.objectContaining({ phase: 'live', frame: { width: 960, height: 433, pageWidth: 1280 } })]);
  });
});

describe('what the agent is doing', () => {
  const call = (id: string, command: string) => ({ tool_calls: [{ id, name: 'Bash', args: { command } }] });

  it('captions the latest call the stream says is still running, and clears a moment after the last ends', () => {
    const session = new BrowserViewSession();
    const stream = new BrowserUseWatch();
    const see = (type: string, event: object) => {
      const use = stream.seen(type, event);
      if (use) session.agentUsed(use);
    };
    see('tool_calls', call('a', 'agent-browser open example.com'));
    expect(session.getSnapshot().agent).toEqual({ key: 'opening', detail: 'example.com' });
    see('tool_calls', call('b', 'agent-browser snapshot -i'));
    expect(session.getSnapshot().agent?.key).toBe('reading');
    see('tool_call_result', { tool_call_id: 'b' });
    expect(session.getSnapshot().agent?.key).toBe('opening');
    see('tool_call_result', { tool_call_id: 'a' });
    expect(session.getSnapshot().agent?.key).toBe('opening');
    nextTimer();
    expect(session.getSnapshot().agent).toBeNull();
  });

  it('lets go of a call never heard to end, as a dropped stream leaves one', () => {
    const session = new BrowserViewSession();
    const command = 'agent-browser wait --text Results';
    session.agentUsed({ id: 'a', command, done: false, running: command });
    vi.advanceTimersByTime(59000);
    expect(session.getSnapshot().agent?.key).toBe('waiting');
    vi.advanceTimersByTime(1000);
    expect(session.getSnapshot().agent).toBeNull();
  });

  it.each([
    ['agent-browser open https://news.example.com/a?b=1', { key: 'opening', detail: 'news.example.com' }],
    ['cd /tmp && agent-browser --json click @e3 && agent-browser snapshot', { key: 'clicking', detail: null }],
    ['agent-browser find text "Continue with email" click', { key: 'clickingNamed', detail: 'Continue with email' }],
    ['agent-browser find role button', { key: 'reading', detail: null }],
    ["agent-browser fill @e5 'search terms'", { key: 'typing', detail: null }],
    ['agent-browser press Enter', { key: 'pressing', detail: 'Enter' }],
    ['agent-browser screenshot out.png', { key: 'screenshot', detail: null }],
    ['agent-browser frobnicate', { key: 'using', detail: null }],
    ['agent-browser open', { key: 'using', detail: null }],
    ['ls', null],
  ])('reads %s', (command, doing) => {
    expect(describeBrowserCommand(command)).toEqual(doing);
  });

  it('keeps a long name short', () => {
    expect(describeBrowserCommand(`agent-browser find text "${'x'.repeat(60)}" click`)?.detail).toHaveLength(40);
  });
});

describe('the stream contract', () => {
  it('reads a frame and what acknowledges it', () => {
    const raw = JSON.stringify({ type: 'frame', seq: 4, data: 'AA', metadata: { deviceWidth: 1280, deviceHeight: 720 } });
    expect(readStreamMessage(raw)).toEqual({ kind: 'frame', jpegBase64: 'AA', pageWidth: 1280, ack: '{"type":"ack","seq":4}' });
  });

  it('reads the active tab as the page, and ignores what the viewer has no use for', () => {
    const tabs = [
      { active: false, url: 'https://a.example', tabId: 't1', targetId: 'A1' },
      { active: true, url: 'https://b.example', tabId: 't2', targetId: 'B2' },
    ];
    expect(readStreamMessage(JSON.stringify({ type: 'tabs', tabs }))).toEqual({
      kind: 'page', tab: 'B2', said: {
        pageUrl: 'https://b.example',
        tabs: [
          { id: 'A1', url: 'https://a.example', title: '', active: false, loading: false },
          { id: 'B2', url: 'https://b.example', title: '', active: true, loading: false },
        ],
      },
    });
    // Without a target, the tab's short name; without either, nothing to tell tabs apart by.
    expect(readStreamMessage(JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'x', tabId: 't3' }] })))
      .toEqual({ kind: 'page', tab: 't3', said: { pageUrl: 'x', tabs: [] } });
    expect(readStreamMessage(JSON.stringify({ type: 'tabs', tabs: [{ active: true, url: 'x' }] })))
      .toEqual({ kind: 'page', tab: null, said: { pageUrl: 'x', tabs: [] } });
    // A list that marks its tabs and none shown says no tab is, and leaves the
    // address as it was; one that marks none is read by its first.
    expect(readStreamMessage(JSON.stringify({ type: 'tabs', tabs: [{ active: false, url: 'https://a.example', targetId: 'A' }] })))
      .toEqual({ kind: 'page', tab: null, said: { pageLoading: false, tabs: [{ id: 'A', url: 'https://a.example', title: '', active: false, loading: false }] } });
    expect(readStreamMessage(JSON.stringify({ type: 'tabs', tabs: [{ url: 'https://a.example', targetId: 'A' }] })))
      .toEqual({ kind: 'page', tab: 'A', said: { pageUrl: 'https://a.example', tabs: [{ id: 'A', url: 'https://a.example', title: '', active: true, loading: false }] } });
    // The video stream says whether each tab is loading, and how many tabs the
    // computer closed for room; the engine's says neither.
    const video = { type: 'tabs', closedForRoom: 2, tabs: [
      { active: true, url: '', targetId: 'N', loading: true },
      { active: false, url: 'https://c.example', targetId: 'C', loading: true },
    ] };
    // A tab a click just opened, on no page yet, says nothing of the address:
    // read as blank, the start page would cover it until it commits.
    expect(readStreamMessage(JSON.stringify(video))).toEqual({
      kind: 'page', tab: 'N', said: {
        pageLoading: true, closedForRoom: 2,
        tabs: [
          { id: 'N', url: '', title: '', active: true, loading: true },
          { id: 'C', url: 'https://c.example', title: '', active: false, loading: true },
        ],
      },
    });
    expect(readStreamMessage(JSON.stringify({ ...video, closedForRoom: -1 })))
      .not.toHaveProperty('said.closedForRoom');
    expect(readStreamMessage(JSON.stringify({ type: 'tabs' }))).toBeNull();
    expect(readStreamMessage(JSON.stringify({ type: 'status' }))).toBeNull();
    expect(readStreamMessage('not json')).toBeNull();
  });

  it('reads a video chunk: its keyframe flag, capture time and access unit', () => {
    const { data } = videoChunk(true, 1_733_300_000_123_456, [0, 0, 0, 1, 0x67]);
    const chunk = readVideoChunk(data);
    expect(chunk?.key).toBe(true);
    expect(chunk?.timestampUs).toBe(1_733_300_000_123_456);
    expect([...(chunk?.data ?? [])]).toEqual([0, 0, 0, 1, 0x67]);
    expect(readVideoChunk(videoChunk(false).data)?.key).toBe(false);
    // A header with no picture behind it, or less than a header.
    expect(readVideoChunk(new ArrayBuffer(9))).toBeNull();
    expect(readVideoChunk(new ArrayBuffer(3))).toBeNull();
  });

  it('reads a new encoding, and a browser that cannot be watched as video', () => {
    expect(readStreamMessage(JSON.stringify(videoMeta()))).toEqual({
      kind: 'video', codec: VIDEO_CODEC, width: 1280, height: 800, pageWidth: 1280,
    });
    expect(readStreamMessage(JSON.stringify({ ...videoMeta(), pageWidth: undefined })))
      .toEqual(expect.objectContaining({ kind: 'video', pageWidth: null }));
    expect(readStreamMessage(JSON.stringify({ ...videoMeta(), codec: '' }))).toBeNull();
    expect(readStreamMessage(JSON.stringify({ ...videoMeta(), width: 0 }))).toBeNull();
    expect(readStreamMessage(JSON.stringify({ type: 'unavailable' }))).toEqual({ kind: 'unavailable' });
  });

  it('dials video with its signed query and no pacing, and asks for a keyframe in the stream\'s words', () => {
    const url = new URL(videoSocketUrl('https://view.example.com/b/tok/video?signed=1'));
    expect(url.protocol).toBe('wss:');
    expect(url.pathname).toBe('/b/tok/video');
    expect(url.searchParams.get('signed')).toBe('1');
    expect(url.searchParams.has('pacing')).toBe(false);
    expect(url.searchParams.has('maxFps')).toBe(false);
    expect(new URL(videoSocketUrl('http://127.0.0.1:9/b/video')).protocol).toBe('ws:');
    expect(JSON.parse(KEYFRAME_REQUEST)).toEqual({ type: 'keyframe' });
  });

  it('reads a page the showing tab went to, which names no tab', () => {
    expect(readStreamMessage(JSON.stringify({ type: 'url', url: 'https://accounts.example/signin' })))
      .toEqual({ kind: 'page', tab: null, said: { pageUrl: 'https://accounts.example/signin' } });
    expect(readStreamMessage(JSON.stringify({ type: 'url' }))).toBeNull();
  });

  it('encodes the mouse and keys the way the page needs them', () => {
    const shift = { ...NO_MODIFIERS, shift: true };
    const [mouse] = encodeInput({ kind: 'mouse', event: 'down', x: 1, y: 2, button: 'left', clickCount: 2, modifiers: shift });
    expect(JSON.parse(mouse)).toEqual({ type: 'input_mouse', eventType: 'mousePressed', x: 1, y: 2, button: 'left', clickCount: 2, modifiers: 8 });
    const [move] = encodeInput({ kind: 'mouse', event: 'move', x: 1, y: 2, modifiers: NO_MODIFIERS });
    expect(JSON.parse(move)).toEqual({ type: 'input_mouse', eventType: 'mouseMoved', x: 1, y: 2, button: 'none', modifiers: 0 });
    const [key] = encodeInput({ kind: 'key', event: 'down', key: 'Enter', code: 'Enter', keyCode: 13, modifiers: NO_MODIFIERS });
    expect(JSON.parse(key)).toEqual({ type: 'input_keyboard', eventType: 'keyDown', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, text: '\r', modifiers: 0 });
  });

  const key = (event: 'down' | 'up', over: { key?: string; code?: string; keyCode?: number; ctrl?: boolean } = {}) => {
    const { ctrl = false, ...fields } = over;
    const [wire] = encodeInput({ kind: 'key', event, key: 'a', code: 'KeyA', keyCode: 65, ...fields, modifiers: { ...NO_MODIFIERS, ctrl } });
    return JSON.parse(wire);
  };

  it('gives a printable key its text on the way down only', () => {
    expect(key('down')).toMatchObject({ text: 'a', windowsVirtualKeyCode: 65 });
    expect(key('up')).not.toHaveProperty('text');
  });

  it('makes Enter act, and leaves a shortcut without text', () => {
    expect(key('down', { key: 'Enter', code: 'Enter', keyCode: 13 })).toMatchObject({ text: '\r' });
    expect(key('down', { key: 'Backspace', code: 'Backspace', keyCode: 8 })).not.toHaveProperty('text');
    expect(key('down', { ctrl: true })).toMatchObject({ modifiers: 2 });
    expect(key('down', { ctrl: true })).not.toHaveProperty('text');
  });

  const typed = (text: string) => encodeInput({ kind: 'text', text }).map((wire) => JSON.parse(wire).text);

  it('sends text a character at a time, since a longer char event never arrives', () => {
    expect(typed('ab 你')).toEqual(['a', 'b', ' ', '你']);
  });

  it('keeps an emoji whole and folds line endings', () => {
    expect(typed('😀\r\nx')).toEqual(['😀', '\n', 'x']);
  });

  it('has nothing to send for no text', () => {
    expect(typed('')).toEqual([]);
  });
});

describe('closing the browser', () => {
  async function live(answers: BrowserViewAnswer[] = [running(), { state: 'idle' }]) {
    const h = harness(answers);
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    return h;
  }

  it('closes it for this viewer and shows it closed, with its hold gone', async () => {
    const h = await live();
    h.session.takeControl();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');

    await expect(h.session.closeBrowser()).resolves.toBeNull();
    expect(h.close).toHaveBeenCalledWith(h.session.holder);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'idle', control: 'none', frame: null, pageUrl: null });
    expect(h.sockets[0].closed).toBe(true);
    await h.settle();
    // Closed is what the server would say: nothing is asked or dialed.
    expect(h.ask).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('never shows the stream the close ends as lost', async () => {
    const h = await live();
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const closing = h.session.closeBrowser();
    h.sockets[0].onclose?.({ code: 1006 });
    expect(h.session.getSnapshot().phase).toBe('live');
    answer(null);
    await closing;
    expect(h.phases).not.toContain('reconnecting');
    expect(h.sockets).toHaveLength(1);
    expect(h.phases.at(-1)).toBe('idle');
  });

  it('looks again when the browser stays open but its stream ended meanwhile', async () => {
    const h = await live([running(), running()]);
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const closing = h.session.closeBrowser();
    h.sockets[0].onclose?.({ code: 1006 });
    answer('failed');
    await expect(closing).resolves.toBe('failed');
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(h.sockets).toHaveLength(2);
  });

  it('ends a visit still under way, which would open the browser again', async () => {
    const h = await live();
    let granted: (held: boolean) => void = () => {};
    h.control.mockReturnValueOnce(new Promise((resolve) => { granted = resolve; }));
    const visited = h.session.visit('https://example.com/a');
    await h.settle();
    expect(h.control).toHaveBeenLastCalledWith(h.session.holder, 'take');
    expect(h.session.getSnapshot().visiting).toBe('https://example.com/a');

    await expect(h.session.closeBrowser()).resolves.toBeNull();
    expect(h.session.getSnapshot().visiting).toBeNull();
    granted(true);
    await expect(visited).resolves.toBeNull();
    await h.settle();
    expect(h.navigate).not.toHaveBeenCalled();
    expect(h.ask.mock.calls.map(([want]) => want)).not.toContain('start');
  });

  it('sends one close for a second asked while the first is on its way, so a later visit keeps its browser', async () => {
    const h = await live([running(), running('https://view.example.com/b/again')]);
    const answers: ((refusal: BrowserCloseRefusal | null) => void)[] = [];
    h.close.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }));
    const first = h.session.closeBrowser();
    const second = h.session.closeBrowser();
    expect(h.close).toHaveBeenCalledTimes(1);
    answers[0](null);
    await expect(first).resolves.toBeNull();
    await expect(second).resolves.toBeNull();
    expect(h.session.getSnapshot().phase).toBe('idle');

    // The browser opened again: a close answered late must not idle it.
    h.session.open();
    await h.settle();
    h.sockets.at(-1)?.onmessage?.(frame());
    expect(h.session.getSnapshot().phase).toBe('live');
    answers[1]?.(null);
    await h.settle();
    expect(h.session.getSnapshot().phase).toBe('live');
    expect(h.sockets.at(-1)?.closed).toBe(false);
  });

  it('holds a visit asked while a close is on its way until it lands, then opens the browser again for it', async () => {
    const h = await live([running(), running('https://view.example.com/b/again')]);
    h.session.takeControl();
    await h.settle();
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const closing = h.session.closeBrowser();
    // The page still shows live and held, so the address field takes it.
    const visited = h.session.visit('https://example.com/b');
    await h.settle();
    expect(h.navigate).not.toHaveBeenCalled();

    answer(null);
    await closing;
    await h.settle();
    expect(h.ask.mock.calls.map(([want]) => want)).toEqual(['look', 'start']);
    h.sockets.at(-1)?.onmessage?.(frame());
    await expect(visited).resolves.toBeNull();
    expect(h.navigate).toHaveBeenCalledTimes(1);
    expect(h.navigate).toHaveBeenLastCalledWith(h.session.holder, { action: 'open', url: 'https://example.com/b' });
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', control: 'held' });
  });

  it('goes on the open browser for a visit asked while a close that left it open was on its way', async () => {
    const h = await live();
    h.session.takeControl();
    await h.settle();
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const closing = h.session.closeBrowser();
    const visited = h.session.visit('https://example.com/b');
    await h.settle();
    expect(h.navigate).not.toHaveBeenCalled();

    answer('held');
    await expect(closing).resolves.toBe('held');
    await expect(visited).resolves.toBeNull();
    expect(h.navigate).toHaveBeenCalledWith(h.session.holder, { action: 'open', url: 'https://example.com/b' });
    expect(h.ask).toHaveBeenCalledTimes(1);
  });

  it('holds a visit on a later watch until a close sent on an earlier one lands, then opens the browser again', async () => {
    const h = harness([running(), running('https://view.example.com/b/again'), running('https://view.example.com/b/third')]);
    const stop = h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const closing = h.session.closeBrowser();
    // The tab went to the background and back while the close waits.
    stop();
    h.watch();
    await h.settle();
    h.sockets.at(-1)?.onmessage?.(frame());
    expect(h.session.getSnapshot().phase).toBe('live');
    const visited = h.session.visit('https://example.com/b');
    await h.settle();
    expect(h.actions()).not.toContain('take');
    expect(h.navigate).not.toHaveBeenCalled();

    answer(null);
    await closing;
    await h.settle();
    // The close shows on the watch there now, so the visit opens the browser with no look between.
    expect(h.ask.mock.calls.map(([want]) => want)).toEqual(['look', 'look', 'start']);
    h.sockets.at(-1)?.onmessage?.(frame());
    await expect(visited).resolves.toBeNull();
    expect(h.navigate).toHaveBeenCalledTimes(1);
    expect(h.navigate).toHaveBeenLastCalledWith(h.session.holder, { action: 'open', url: 'https://example.com/b' });
  });

  it('sends no second close while one sent on an earlier watch is on its way, and shows it closed on the watch there now', async () => {
    const h = harness([running(), running('https://view.example.com/b/again')]);
    const stop = h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    let answer: (refusal: BrowserCloseRefusal | null) => void = () => {};
    h.close.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    const first = h.session.closeBrowser();
    stop();
    h.watch();
    await h.settle();
    h.sockets.at(-1)?.onmessage?.(frame());
    const second = h.session.closeBrowser();
    expect(h.close).toHaveBeenCalledTimes(1);
    // The stream the close ends on this watch is not one lost either.
    h.sockets.at(-1)?.onclose?.({ code: 1006 });
    expect(h.session.getSnapshot().phase).toBe('live');

    answer(null);
    await expect(first).resolves.toBeNull();
    await expect(second).resolves.toBeNull();
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'idle', frame: null, pageUrl: null });
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('keeps the closes of a workspace moved to another computer apart', async () => {
    const h = harness([running(), running('https://view.example.com/b/elsewhere')]);
    const stop = h.watch('computer-1');
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    const answers: ((refusal: BrowserCloseRefusal | null) => void)[] = [];
    h.close.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }));
    const first = h.session.closeBrowser();
    stop();
    h.watch('computer-2');
    await h.settle();
    h.sockets.at(-1)?.onmessage?.(frame());
    const second = h.session.closeBrowser();
    expect(h.close).toHaveBeenCalledTimes(2);

    // The first computer's browser closing leaves the second's on screen.
    answers[0](null);
    await expect(first).resolves.toBeNull();
    expect(h.session.getSnapshot().phase).toBe('live');
    answers[1](null);
    await expect(second).resolves.toBeNull();
    expect(h.session.getSnapshot().phase).toBe('idle');
  });

  it('leaves the view as it is when the browser stays open', async () => {
    const h = await live();
    h.close.mockResolvedValueOnce('held');
    await expect(h.session.closeBrowser()).resolves.toBe('held');
    h.close.mockRejectedValueOnce(new Error('down'));
    await expect(h.session.closeBrowser()).resolves.toBe('failed');
    expect(h.sockets[0].closed).toBe(false);
    expect(h.ask).toHaveBeenCalledTimes(1);
  });
});

describe('a page sized to the view', () => {
  const VIEW = { width: 700, height: 900 };

  async function live() {
    const h = harness([running()]);
    h.session.stream.setViewSize(VIEW);
    // Settled before there is a stream to fit: nothing is asked.
    nextTimer();
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    return h;
  }

  it('fits the page to the view once the stream is up, with nobody holding it', async () => {
    const h = await live();
    expect(h.fit.mock.calls).toEqual([[h.session.holder, VIEW]]);
    expect(h.control).not.toHaveBeenCalled();
  });

  it('asks nothing before the view has a size, and fits once it has one', async () => {
    const h = harness([running()]);
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    expect(h.fit).not.toHaveBeenCalled();
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, VIEW);
  });

  it('follows a resize once it settles, held or not', async () => {
    const h = await live();
    h.session.stream.setViewSize({ width: 640.4, height: 880 });
    h.session.stream.setViewSize({ width: 620, height: 880 });
    expect(h.fit).toHaveBeenCalledTimes(1);
    nextTimer();
    expect(h.fit).toHaveBeenCalledTimes(2);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, { width: 620, height: 880 });

    h.session.takeControl();
    await h.settle();
    expect(h.control).toHaveBeenLastCalledWith(h.session.holder, 'take');
  });

  it('asks for the view again when an older ask is answered taken after a newer one, which it may have undone', async () => {
    const h = await live();
    await h.settle();
    const answers: ((answer: BrowserFitAnswer) => void)[] = [];
    h.fit.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }));
    const older = { width: 640, height: 880 };
    const newer = { width: 600, height: 880 };
    h.session.stream.setViewSize(older);
    nextTimer();
    h.session.stream.setViewSize(newer);
    nextTimer();
    expect(h.fit).toHaveBeenCalledTimes(3);
    // The machine took the newer first, then the older over it.
    answers[1]({ size: newer, kept: false });
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(3);
    answers[0]({ size: older, kept: false });
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(4);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, newer);

    // The re-ask's own answer, and a stale one at the size the view still has, end it.
    answers[2]({ size: newer, kept: false });
    await h.settle();
    vi.advanceTimersByTime(60_000);
    expect(h.fit).toHaveBeenCalledTimes(4);
  });

  it('leaves a page it sized alone on frames of another shape, which another view may have asked for', async () => {
    const h = await live();
    await h.settle();
    vi.advanceTimersByTime(60_000);
    h.sockets[0].onmessage?.(frame(2));
    h.sockets[0].onmessage?.(frame(3));
    expect(h.fit).toHaveBeenCalledTimes(1);
  });

  const showing = (tab: string, url = 'https://a.example') =>
    ({ data: JSON.stringify({ type: 'tabs', tabs: [{ active: true, url, targetId: tab }] }) });

  it('fits at once when another tab shows, and not on a navigation in the same tab', async () => {
    const h = await live();
    h.sockets[0].onmessage?.(showing('A'));
    h.sockets[0].onmessage?.(showing('A', 'https://b.example'));
    expect(h.fit).toHaveBeenCalledTimes(1);
    h.sockets[0].onmessage?.(showing('B'));
    expect(h.fit).toHaveBeenCalledTimes(2);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, VIEW);
  });

  it('keeps a retry that came due with no view to fit, for when the view comes back at that size', async () => {
    const h = await live();
    await h.settle();
    const other = { width: 600, height: 900 };
    h.fit.mockResolvedValueOnce({ size: null, kept: false });
    h.session.stream.setViewSize(other);
    nextTimer();
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(2);
    h.session.stream.setViewSize(null);
    vi.advanceTimersByTime(300);
    vi.advanceTimersByTime(10_000);
    expect(h.fit).toHaveBeenCalledTimes(2);
    h.session.stream.setViewSize(other);
    nextTimer();
    expect(h.fit).toHaveBeenCalledTimes(3);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, other);
  });

  it('asks afresh for a holder whose take came while a resize settled back on the size last asked', async () => {
    const h = await live();
    await h.settle();
    const other = { width: 600, height: 900 };
    h.fit.mockResolvedValue({ size: null, kept: false });
    h.session.stream.setViewSize(other);
    vi.advanceTimersByTime(300);
    await h.settle();
    // The page left it as it was every time, until the retries ran out.
    for (let retry = 0; retry < 6; retry += 1) {
      vi.advanceTimersByTime(10_000);
      await h.settle();
    }
    expect(h.fit).toHaveBeenCalledTimes(8);
    vi.advanceTimersByTime(10_000);
    expect(h.fit).toHaveBeenCalledTimes(8);

    h.session.stream.setViewSize(VIEW);
    h.session.takeControl();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    h.session.stream.setViewSize(other);
    vi.advanceTimersByTime(300);
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(9);
    // A fresh ask has its own retries.
    vi.advanceTimersByTime(10_000);
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(10);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, other);
  });

  it('fits the page to the holder as soon as their take is granted, whatever another view left it at', async () => {
    const h = await live();
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(1);
    h.session.takeControl();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    expect(h.fit).toHaveBeenCalledTimes(2);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, VIEW);
  });

  it('leaves a page that keeps its own size alone, until the view changes', async () => {
    const h = await live();
    h.fit.mockResolvedValue({ size: null, kept: true });
    h.session.stream.setViewSize({ width: 600, height: 900 });
    nextTimer();
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(10_000);
    h.sockets[0].onmessage?.(frame(2));
    expect(h.fit).toHaveBeenCalledTimes(2);
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    expect(h.fit).toHaveBeenCalledTimes(3);
  });

  it('asks again a while after the page was left as it was, a few times, with no frames to go by', async () => {
    const h = harness([running()]);
    h.fit.mockResolvedValue({ size: null, kept: false });
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    for (let ask = 1; ask <= 7; ask++) {
      await h.settle();
      expect(h.fit).toHaveBeenCalledTimes(ask);
      vi.advanceTimersByTime(10_000);
    }
    await h.settle();
    vi.advanceTimersByTime(60_000);
    expect(h.fit).toHaveBeenCalledTimes(7);
  });

  it('asks again a while after an ask that went unanswered', async () => {
    const h = harness([running()]);
    h.fit.mockRejectedValueOnce(new Error('down'));
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(10_000);
    expect(h.fit).toHaveBeenCalledTimes(2);
  });

  it('asks nothing while the stream is still coming up', async () => {
    const h = harness([running()]);
    h.watch();
    await h.settle();
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    expect(h.fit).not.toHaveBeenCalled();
    h.sockets[0].onmessage?.(frame());
    expect(h.fit).toHaveBeenCalledTimes(1);
  });

  it('asks again once a resize settles back to the size whose retry came due while it settled', async () => {
    const h = harness([running()]);
    h.fit.mockResolvedValue({ size: null, kept: false });
    h.session.stream.setViewSize(VIEW);
    nextTimer();
    h.watch();
    await h.settle();
    h.sockets[0].onmessage?.(frame());
    await h.settle();
    expect(h.fit).toHaveBeenCalledTimes(1);
    // A size that comes and goes just before the retry is due.
    vi.advanceTimersByTime(9_900);
    h.session.stream.setViewSize({ width: 600, height: 900 });
    h.session.stream.setViewSize(VIEW);
    vi.advanceTimersByTime(200);
    expect(h.fit).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(100);
    expect(h.fit).toHaveBeenCalledTimes(2);
    expect(h.fit).toHaveBeenLastCalledWith(h.session.holder, VIEW);
  });

  it('fits again on a new connection', async () => {
    const h = await live();
    h.sockets[0].onclose?.({ code: 1006 });
    nextTimer();
    expect(h.sockets).toHaveLength(2);
    h.sockets[1].onmessage?.(frame());
    expect(h.fit).toHaveBeenCalledTimes(2);
  });

});

describe('a browser the desktop app draws natively', () => {
  const PAGE: BrowserPage = {
    url: 'https://example.com/a',
    tabs: [
      { id: 't-1', url: 'https://example.com/other', active: false },
      { id: 't-2', url: 'https://example.com/a', active: true },
    ],
    needsChrome: false,
  };

  function nativeHarness(answers: BrowserViewAnswer[]) {
    const h = harness(answers);
    const app = fakeNativeHost();
    const watchNative = () => h.session.watch({
      ask: h.ask, control: h.control, fit: h.fit, close: h.close, navigate: h.navigate,
      local: true, computer: 'computer-1', native: app.host,
    });
    return { ...h, ...app, watchNative };
  }

  const native = (): BrowserViewAnswer => ({ state: 'running', url: 'https://view.example.com/b/tok', native: true });

  it('opens no stream and sizes no page, and is live on the app\'s word', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    expect(h.sockets).toHaveLength(0);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', native: { signin: 'none' }, frame: null });
    h.session.stream.setViewSize({ width: 700, height: 900 });
    nextTimer();
    h.push(PAGE);
    await h.settle();
    expect(h.fit).not.toHaveBeenCalled();
  });

  it('takes the page and a Google sign-in from the app', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.push(PAGE);
    expect(h.session.getSnapshot()).toMatchObject({ pageUrl: 'https://example.com/a', native: { signin: 'none' } });
    h.push({ ...PAGE, url: 'https://accounts.google.com/signin', needsChrome: true });
    expect(h.session.getSnapshot()).toMatchObject({ pageUrl: 'https://accounts.google.com/signin', native: { signin: 'needed' } });
    h.push({ ...PAGE, url: 'https://accounts.google.com/signin', needsChrome: true, chromeSignin: 'open' });
    expect(h.session.getSnapshot().native).toEqual({ signin: 'open' });
  });

  it('says so when this Mac has no Chrome to sign in with, until the sign-in page goes', async () => {
    const h = nativeHarness([native()]);
    h.host.openChromeSignin.mockResolvedValueOnce({ ok: false, reason: 'no_chrome' });
    h.watchNative();
    await h.settle();
    h.push({ ...PAGE, needsChrome: true });
    await h.session.native.openChromeSignin();
    expect(h.session.getSnapshot().native).toEqual({ signin: 'needed', reason: 'no_chrome' });
    h.push(PAGE);
    expect(h.session.getSnapshot().native).toEqual({ signin: 'none' });
  });

  it('offers no sign-in on a shell that cannot open Chrome', async () => {
    const h = nativeHarness([native()]);
    const stop = h.session.watch({
      ask: h.ask, control: h.control, fit: h.fit, close: h.close, navigate: h.navigate,
      local: true, computer: 'computer-1', native: { ...h.host, openChromeSignin: null },
    });
    await h.settle();
    h.push({ ...PAGE, needsChrome: true });
    expect(h.session.getSnapshot().native).toEqual({ signin: 'none' });
    stop();
  });

  it('takes the page for a Chrome sign-in, opens none while another holds it, and keeps it while signing in', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.push({ ...PAGE, needsChrome: true });
    h.control.mockResolvedValueOnce(false);
    await h.session.native.openChromeSignin();
    expect(h.host.openChromeSignin).not.toHaveBeenCalled();
    expect(h.session.getSnapshot().control).toBe('none');
    await h.session.native.openChromeSignin();
    expect(h.host.openChromeSignin).toHaveBeenCalledTimes(1);
    expect(h.session.getSnapshot().control).toBe('held');
    // Signing in in Chrome is the person using the page: the hold is renewed, never left to idle.
    h.push({ ...PAGE, needsChrome: true, chromeSignin: 'open' });
    for (let i = 0; i < 20; i += 1) {
      nextTimer();
      await h.settle();
    }
    expect(h.session.getSnapshot().control).toBe('held');
    expect(h.actions()).not.toContain('release');
  });

  it('streams the page from a run of the app that does not host the browser', async () => {
    const h = nativeHarness([native(), native()]);
    h.pageIs(null);
    h.watchNative();
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(h.sockets).toHaveLength(1);
    expect(h.sockets[0].url).toMatch(/^wss:\/\/view\.example\.com\/b\/tok\?/);
    expect(h.session.getSnapshot().native).toBeNull();
    expect(h.pages.size).toBe(0);
  });

  it('draws natively again once the browser another run hosted ends and this one hosts the next', async () => {
    const h = nativeHarness([native(), native(), { state: 'idle' }, native()]);
    h.pageIs(null);
    h.watchNative();
    await h.settle();
    expect(h.session.getSnapshot().native).toBeNull();
    h.pageIs(PAGE);
    h.sockets[0].onclose?.({ code: 1008 });
    await h.settle();
    expect(h.session.getSnapshot().phase).toBe('idle');
    h.session.poke();
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(4);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', native: { signin: 'none' } });
  });

  it('draws natively again once the person closes the browser another run hosted and this one hosts the next', async () => {
    const h = nativeHarness([native(), native(), native()]);
    h.pageIs(null);
    h.watchNative();
    await h.settle();
    expect(h.session.getSnapshot().native).toBeNull();
    await expect(h.session.closeBrowser()).resolves.toBeNull();
    h.pageIs(PAGE);
    h.session.poke();
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(3);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', native: { signin: 'none' } });
  });

  it('knows the page the app already shows, before any change is pushed', async () => {
    const h = nativeHarness([native()]);
    h.pageIs(PAGE);
    h.watchNative();
    await h.settle();
    expect(h.session.getSnapshot()).toMatchObject({ native: { signin: 'none' }, pageUrl: 'https://example.com/a' });
  });

  it('looks again once the app\'s tabs all close, and shows the browser closed', async () => {
    const h = nativeHarness([native(), { state: 'idle' }]);
    h.watchNative();
    await h.settle();
    h.push(PAGE);
    expect(h.ask).toHaveBeenCalledTimes(1);
    h.push({ ...PAGE, url: null, tabs: [] });
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'idle', native: null, pageUrl: null });
    expect(h.pages.size).toBe(0);
  });

  it('does not look again on an app that has shown no tab yet', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.push({ ...PAGE, url: null, tabs: [] });
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(1);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', native: { signin: 'none' } });
  });

  it('hands back on Shift+Esc in the native page, only while held', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.handBack();
    await h.settle();
    expect(h.actions()).toEqual([]);
    h.touch();
    await h.settle();
    h.handBack();
    await h.settle();
    expect(h.actions()).toEqual(['take', 'release']);
    expect(h.session.getSnapshot().control).toBe('none');
  });

  it('takes control at the person\'s first touch, once, and hands back with no releases', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.touch();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    h.touch();
    await h.settle();
    expect(h.actions()).toEqual(['take']);
    h.session.releaseControl();
    await h.settle();
    expect(h.control.mock.calls.at(-1)).toEqual([h.session.holder, 'release', []]);
  });

  it('keeps a hold while the person uses the page, and lets go of one left unused', async () => {
    const h = nativeHarness([native()]);
    h.watchNative();
    await h.settle();
    h.session.takeControl();
    await h.settle();
    for (let i = 0; i < 8; i += 1) {
      h.active();
      nextTimer();
      await h.settle();
    }
    expect(h.session.getSnapshot().control).toBe('held');
    for (let i = 0; i < 8 && h.session.getSnapshot().control === 'held'; i += 1) {
      nextTimer();
      await h.settle();
    }
    expect(h.session.getSnapshot().control).toBe('none');
    expect(h.actions()).toContain('release');
  });

  it('keeps a hold while watched on a shell that never says the page is used', async () => {
    const h = nativeHarness([native()]);
    h.session.watch({
      ask: h.ask, control: h.control, fit: h.fit, close: h.close, navigate: h.navigate,
      local: true, computer: 'computer-1', native: { ...h.host, onActive: null },
    });
    await h.settle();
    h.session.takeControl();
    await h.settle();
    for (let i = 0; i < 8; i += 1) {
      nextTimer();
      await h.settle();
    }
    expect(h.session.getSnapshot().control).toBe('held');
    expect(h.actions().filter((action) => action === 'release')).toEqual([]);
  });

  it('shows no address once the app\'s last tab closes, even while the browser stays open', async () => {
    const h = nativeHarness([native(), native()]);
    h.watchNative();
    await h.settle();
    h.push(PAGE);
    expect(h.session.getSnapshot().pageUrl).toBe('https://example.com/a');
    h.push({ ...PAGE, url: null, tabs: [] });
    await h.settle();
    expect(h.ask).toHaveBeenCalledTimes(2);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', pageUrl: null });
  });

  it('stops listening to the app, and is no longer native, once nobody watches', async () => {
    const h = nativeHarness([native()]);
    const stop = h.watchNative();
    await h.settle();
    expect(h.pages.size).toBe(1);
    expect(h.touches.size).toBe(1);
    stop();
    expect(h.pages.size).toBe(0);
    expect(h.touches.size).toBe(0);
    expect(h.session.getSnapshot().native).toBeNull();
  });

  it('listens once across looks on the same watch', async () => {
    const h = nativeHarness([native(), native()]);
    h.watchNative();
    await h.settle();
    h.session.retry();
    await h.settle();
    expect(h.pages.size).toBe(1);
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'live', native: { signin: 'none' } });
  });

  it('streams as before from a server that does not say native', async () => {
    const h = nativeHarness([running()]);
    h.watchNative();
    await h.settle();
    expect(h.sockets).toHaveLength(1);
    expect(h.pages.size).toBe(0);
    expect(h.session.getSnapshot().native).toBeNull();
  });

  it('leaves native mode when the browser is found closed', async () => {
    const h = nativeHarness([native(), { state: 'idle' }]);
    h.watchNative();
    await h.settle();
    h.session.retry();
    await h.settle();
    expect(h.session.getSnapshot()).toMatchObject({ phase: 'idle', native: null });
    expect(h.pages.size).toBe(0);
  });
});
