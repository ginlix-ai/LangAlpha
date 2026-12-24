import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { VideoFeed, type VideoFeedOwner } from '../browserVideo';

/** A decoder that holds what it is given until a test lets it take the chunks,
 *  which empties its queue, and, apart from that, lets pictures out. */
class FakeDecoder {
  static made: FakeDecoder[] = [];
  state: 'unconfigured' | 'configured' | 'closed' = 'unconfigured';
  queued: { type: string }[] = [];
  /** Chunks taken off the queue whose pictures have not come out. */
  taken: { type: string }[] = [];
  resets = 0;

  constructor(private readonly init: { output: (frame: VideoFrame) => void }) {
    FakeDecoder.made.push(this);
  }

  get decodeQueueSize(): number {
    return this.queued.length;
  }

  configure(): void {
    this.state = 'configured';
  }

  reset(): void {
    this.resets += 1;
    this.queued = [];
    this.taken = [];
    this.state = 'unconfigured';
  }

  decode(chunk: { type: string }): void {
    this.queued.push(chunk);
  }

  close(): void {
    this.state = 'closed';
  }

  /** The decoder takes every chunk queued, owing their pictures. */
  accept(): void {
    this.taken.push(...this.queued.splice(0));
  }

  /** The oldest chunk comes out as a picture. */
  emit(): void {
    if (this.taken.length > 0) this.taken.shift();
    else this.queued.shift();
    this.init.output({ displayWidth: 1280, displayHeight: 800, close: () => {} } as unknown as VideoFrame);
  }
}

class FakeChunk {
  type: string;
  constructor(init: { type: string }) {
    this.type = init.type;
  }
}

function owner(): VideoFeedOwner & { frames: number; keyAsks: number; failures: number } {
  const seen = { frames: 0, keyAsks: 0, failures: 0 };
  return Object.assign(seen, {
    frame: () => { seen.frames += 1; },
    askKeyframe: () => { seen.keyAsks += 1; },
    failed: () => { seen.failures += 1; },
  });
}

const chunk = (key: boolean) => ({ key, timestampUs: 1, data: new Uint8Array([0]) });

function started(): { feed: VideoFeed; decoder: FakeDecoder; seen: ReturnType<typeof owner> } {
  const seen = owner();
  const feed = new VideoFeed(seen);
  feed.configure({ kind: 'video', codec: 'avc1.42E033', width: 1280, height: 800, pageWidth: 1280 });
  return { feed, decoder: FakeDecoder.made.at(-1)!, seen };
}

describe('VideoFeed', () => {
  beforeEach(() => {
    FakeDecoder.made = [];
    vi.useFakeTimers();
    vi.stubGlobal('VideoDecoder', FakeDecoder);
    vi.stubGlobal('EncodedVideoChunk', FakeChunk);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it('starts again from a keyframe when a picture is owed and no chunk follows', () => {
    // A page at rest sends nothing after the keyframe that never decoded.
    const { feed, decoder, seen } = started();
    feed.decode(chunk(true));
    vi.advanceTimersByTime(1999);
    expect(seen.keyAsks).toBe(0);
    vi.advanceTimersByTime(1);
    expect(seen.keyAsks).toBe(1);
    expect(decoder.resets).toBe(1);
    expect(seen.failures).toBe(0);
  });

  it('gives video up on a second stall soon after the first', () => {
    const { feed, seen } = started();
    feed.decode(chunk(true));
    vi.advanceTimersByTime(2000);
    feed.decode(chunk(true));
    vi.advanceTimersByTime(2000);
    expect(seen.failures).toBe(1);
  });

  it('owes nothing once every chunk has come out as a picture', () => {
    const { feed, decoder, seen } = started();
    feed.decode(chunk(true));
    feed.decode(chunk(false));
    decoder.emit();
    vi.advanceTimersByTime(1500);
    decoder.emit();
    vi.advanceTimersByTime(5000);
    expect(seen.frames).toBe(2);
    expect(seen.keyAsks).toBe(0);
  });

  it('starts again from a keyframe when a picture is owed for a chunk the decoder already took', () => {
    // The queue empties as the decoder takes a chunk, not as its picture comes out.
    const { feed, decoder, seen } = started();
    feed.decode(chunk(true));
    feed.decode(chunk(false));
    decoder.accept();
    expect(decoder.decodeQueueSize).toBe(0);
    decoder.emit();
    vi.advanceTimersByTime(1999);
    expect(seen.keyAsks).toBe(0);
    vi.advanceTimersByTime(1);
    expect(seen.keyAsks).toBe(1);
    expect(decoder.resets).toBe(1);
  });

  it('drops the deltas a slow decoder cannot take, once, until a keyframe', () => {
    const { feed, decoder, seen } = started();
    feed.decode(chunk(true));
    for (let i = 0; i < 3; i += 1) feed.decode(chunk(false));
    expect(decoder.decodeQueueSize).toBe(4);
    feed.decode(chunk(false));
    feed.decode(chunk(false));
    expect(decoder.decodeQueueSize).toBe(4);
    expect(seen.keyAsks).toBe(1);
    // The keyframe asked for replaces what still waits.
    feed.decode(chunk(true));
    expect(decoder.queued.map((queued) => queued.type)).toEqual(['key']);
    feed.decode(chunk(false));
    expect(decoder.decodeQueueSize).toBe(2);
  });

  it('stops watching once closed', () => {
    const { feed, seen } = started();
    feed.decode(chunk(true));
    feed.close();
    vi.advanceTimersByTime(10_000);
    expect(seen.keyAsks + seen.failures).toBe(0);
  });
});
