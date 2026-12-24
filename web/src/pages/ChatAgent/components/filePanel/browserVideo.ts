import { VIDEO_CODEC, type VideoChunk, type VideoEvent } from './browserProtocol';

/** How long chunks may keep arriving with no picture out of the decoder before
 *  it is started again from a keyframe, and how soon a second such stall gives
 *  video up: bytes arriving and nothing drawn, with no error said, has been seen. */
const STALL_MS = 2000;
const STALL_AGAIN_MS = 10_000;
/** Chunks the decoder may hold before the deltas are dropped until a keyframe:
 *  a decoder slower than the stream would otherwise fall further behind the
 *  page, and hold more of it, for as long as the watch lasts. */
const MAX_QUEUE = 4;

let support: { decoder: typeof VideoDecoder; answer: boolean | Promise<boolean> } | null = null;

/** Whether this page decodes the stream's video: a boolean once known, until
 *  then the promise of one. Asked once for the decoder the page has. */
export function videoSupport(): boolean | Promise<boolean> {
  const decoder = typeof VideoDecoder === 'function' ? VideoDecoder : null;
  if (!decoder) return false;
  if (support?.decoder === decoder) return support.answer;
  const asked = { decoder, answer: false as boolean | Promise<boolean> };
  asked.answer = decoder.isConfigSupported({ codec: VIDEO_CODEC, optimizeForLatency: true })
    .then((found) => found.supported === true, () => false)
    .then((supported) => {
      asked.answer = supported;
      return supported;
    });
  support = asked;
  return asked.answer;
}

/** What a feed needs of the stream it decodes for. */
export interface VideoFeedOwner {
  /** A picture to show, at the page width its encoding named. The feed closes
   *  it once this returns. */
  frame(frame: VideoFrame, pageWidth: number | null): void;
  /** Ask the stream to start again from a keyframe. */
  askKeyframe(): void;
  /** Video cannot show this page; the frames are to show it instead. */
  failed(): void;
}

/**
 * One video socket's decoder. It waits for a keyframe after every configure,
 * since a delta decodes only on the picture before it, and watches for a
 * decoder that takes chunks and gives nothing back.
 */
export class VideoFeed {
  private decoder: VideoDecoder | null = null;
  private config: VideoDecoderConfig | null = null;
  private pageWidth: number | null = null;
  private needKey = true;
  /** When the first chunk since the last picture arrived. */
  private waitingSince: number | null = null;
  /** Fires a stall when no chunk follows to notice it: a page at rest sends none. */
  private stallTimer: ReturnType<typeof setTimeout> | null = null;
  private lastStall: number | null = null;
  /** Chunks given to the decoder whose pictures have not come out. Counted
   *  here, since the decoder's queue empties as it takes a chunk, not as the
   *  chunk's picture comes out, so it can read empty with pictures still owed. */
  private owed = 0;
  private closed = false;

  constructor(private readonly owner: VideoFeedOwner) {}

  /** A new encoding starts: what is still decoding of the last one is dropped,
   *  being at the size or tab it replaces. */
  configure(video: VideoEvent): void {
    if (this.closed) return;
    this.pageWidth = video.pageWidth;
    this.config = { codec: video.codec, codedWidth: video.width, codedHeight: video.height, optimizeForLatency: true };
    this.restart();
  }

  decode(chunk: VideoChunk): void {
    if (this.closed || !this.decoder || this.decoder.state !== 'configured') return;
    const now = Date.now();
    if (this.waitingSince !== null && now - this.waitingSince >= STALL_MS) {
      this.stalled(now);
      if (this.closed) return;
    }
    // Any chunk owes a picture, a delta dropped while a keyframe is awaited
    // too: a keyframe that never comes is a stall as well.
    this.waiting(now);
    if (this.decoder.decodeQueueSize >= MAX_QUEUE) {
      if (!chunk.key) {
        if (!this.needKey) {
          this.needKey = true;
          this.owner.askKeyframe();
        }
        return;
      }
      // What waits is older than this keyframe, which decodes on its own.
      this.restart();
      if (this.closed || this.decoder?.state !== 'configured') return;
    }
    if (this.needKey && !chunk.key) return;
    this.needKey = false;
    this.waiting(now);
    try {
      this.decoder.decode(new EncodedVideoChunk({
        type: chunk.key ? 'key' : 'delta',
        timestamp: chunk.timestampUs,
        data: chunk.data,
      }));
      this.owed += 1;
    } catch {
      this.fail();
    }
  }

  close(): void {
    this.closed = true;
    this.endWaiting();
    this.owed = 0;
    const decoder = this.decoder;
    this.decoder = null;
    if (decoder && decoder.state !== 'closed') decoder.close();
  }

  /** (Re)configures the decoder from the last encoding named, to start at its next keyframe. */
  private restart(): void {
    const config = this.config;
    if (!config) return;
    this.decoder ??= new VideoDecoder({ output: (frame) => this.output(frame), error: () => this.fail() });
    this.needKey = true;
    this.endWaiting();
    // A reset drops what the decoder held, so none of its pictures will come.
    this.owed = 0;
    try {
      if (this.decoder.state === 'configured') this.decoder.reset();
      this.decoder.configure(config);
    } catch {
      this.fail();
    }
  }

  /** A chunk went to the decoder: from now, a picture is owed. */
  private waiting(now: number): void {
    if (this.waitingSince !== null) return;
    this.waitingSince = now;
    this.stallTimer = setTimeout(() => {
      this.stallTimer = null;
      if (!this.closed && this.waitingSince !== null) this.stalled(Date.now());
    }, STALL_MS);
  }

  private endWaiting(): void {
    this.waitingSince = null;
    if (this.stallTimer !== null) clearTimeout(this.stallTimer);
    this.stallTimer = null;
  }

  private stalled(now: number): void {
    if (this.lastStall !== null && now - this.lastStall < STALL_AGAIN_MS) {
      this.fail();
      return;
    }
    this.lastStall = now;
    this.owner.askKeyframe();
    this.restart();
  }

  private output(frame: VideoFrame): void {
    try {
      if (this.closed) return;
      // Pictures still owed for chunks behind this one keep it waiting.
      this.endWaiting();
      this.owed = Math.max(0, this.owed - 1);
      if (this.owed > 0) this.waiting(Date.now());
      this.owner.frame(frame, this.pageWidth);
    } finally {
      frame.close();
    }
  }

  private fail(): void {
    if (this.closed) return;
    this.close();
    this.owner.failed();
  }
}
