import { watchStreamSilence, type StreamSilenceWatch } from '@/lib/streamSilence';
import type { BrowserFit, BrowserFitAnswer } from '../../utils/api/sandbox';
import {
  encodeInput,
  KEYFRAME_REQUEST,
  readStreamMessage,
  readVideoChunk,
  STREAM_FPS,
  streamSocketUrl,
  VIDEO_BEAT_MS,
  videoSocketUrl,
  type BrowserInput,
  type FrameEvent,
  type Modifiers,
  type MouseButton,
} from './browserProtocol';
import type { BrowserServer, BrowserViewState, FrameGeometry } from './browserStream';
import type { PageSurface, RunningAnswer, SurfaceOwner } from './browserSurface';
import { VideoFeed, videoSupport } from './browserVideo';

const NO_MODIFIERS: Modifiers = { alt: false, ctrl: false, meta: false, shift: false };

/** How long a stream that opened has to say what page it is on. One that stays
 *  silent is a daemon whose Chrome is gone, so it is dropped and dialed again, and
 *  the server, asked once those run out, says the browser is closed. A video
 *  stream has as long to draw a picture, or the frames show the page instead. */
const FIRST_MESSAGE_MS = 15000;
/** How long the view's size settles before the page follows it. */
const REFIT_MS = 250;
/** How long after an ask the page left as it was (someone else holds it, a
 *  command or a navigation ran), or that went unanswered, it is asked again, and
 *  how many times in a row: each ask runs a command on the computer, and the
 *  minute these span is as long as another viewer's hold lasts unused. */
const REFIT_AGAIN_MS = 10_000;
const MAX_FIT_RETRIES = 6;

/** What the stream needs of the session beyond any surface's share: its
 *  reconnection, which is the session's, since it asks the server. */
export interface StreamOwner extends SurfaceOwner {
  /** A socket is being dialed. */
  dialing(): void;
  /** The stream is up: it named its page or a frame decoded. */
  up(patch: Partial<BrowserViewState>): void;
  /** The socket to `url` ended with `code`, with no other address to try. */
  closed(code: number, url: string): void;
}

/** The last time this view asked the page to take its size. Asked again once it
 *  no longer stands (another stream, another tab, another size), or a while after
 *  the page left it as it was. Never on the shape of its frames: two views of one
 *  page would each see the other's and take the page back and forth. */
interface FitAsk {
  socket: WebSocket;
  tab: string | null;
  size: BrowserFit;
  /** Asks just before this one, for the same, that the page left as it was or
   *  that went unanswered. */
  retries: number;
  /** Its retry came due while a resize settled, which asks in its place; `held`
   *  where it was a take's, which asks afresh, as the take would have. */
  due?: 'retry' | 'held';
}

/** What a stream that closed before it came up says was refused: the
 *  loopback, or video, whose stream the frames then show for the watch. */
interface Fallback {
  url: string;
  refuses: 'local' | 'video';
}

/**
 * The page as H.264 video or JPEG frames on a socket, painted onto a canvas,
 * with the person's input sent back on it. Video where the answer offers it and
 * this page decodes it, a fraction of the frames' bytes; the frames wherever
 * video fails. Everything past the picture is one stream's, whichever it is.
 * One socket at a time; when it ends for good the session decides what next,
 * since only the server can say whether the browser is still there.
 */
export class StreamSurface implements PageSurface {
  readonly seesInput = true;
  private canvas: HTMLCanvasElement | null = null;
  private socket: WebSocket | null = null;
  /** The loopback never came up this watch, so its streams go through the server. */
  private localRefused = false;
  /** Video failed this watch, so the frames show the page. */
  private videoRefused = false;
  /** The video the answer being shown offers, for streams to its address. */
  private offer: { url: string; video: string } | null = null;
  /** A video stream of this answer came up, so one that drops later is the
   *  stream's, and is redialed as video. */
  private videoCameUp = false;
  /** The current socket's decoder, while it is a video stream. */
  private feed: VideoFeed | null = null;
  /** A dial waiting to learn whether this page decodes video, so it never
   *  opens both streams. */
  private pendingDial: object | null = null;
  /** Where the socket being dialed goes if it closes before its stream comes
   *  up: the server's address behind a loopback one, the frames behind video.
   *  Null once the stream is up, and for a redial, which closes as any other. */
  private fallback: Fallback | null = null;
  /** The stream on the computer's loopback this watch was last told of. */
  private localUrl: string | null = null;
  /** The area the frame is shown in, in page pixels, whose shape the page
   *  takes, within what its computer allows. */
  private viewSize: BrowserFit | null = null;
  private refitTimer: ReturnType<typeof setTimeout> | null = null;
  private lastFit: FitAsk | null = null;
  private fitRetry: ReturnType<typeof setTimeout> | null = null;
  /** The tab this connection last said is showing. */
  private tab: string | null = null;
  /** What the person has down on the page: keys by code, and mouse buttons
   *  where they are. Let go of when the hold ends, since the release itself would
   *  arrive after it and never reach the page: by the machine on a hand-back,
   *  and on the stream when the hold lapsed. */
  private readonly keysDown = new Map<string, Extract<BrowserInput, { kind: 'key' }>>();
  private readonly buttonsDown = new Map<MouseButton, Extract<BrowserInput, { kind: 'mouse' }>>();
  /** Releases let go of while the stream was down: a hand-back takes them to the
   *  machine, and otherwise the next connection sends them once it speaks. */
  private unsentUps: BrowserInput[] = [];
  /** The socket whose frame is on screen. A pointer lands where the person sees
   *  it, so until the current socket paints, the frame shown may be another
   *  page's and a click on it would land on this one. */
  private painted: WebSocket | null = null;
  /** Ends a stream that opened and never spoke. */
  private silence: ReturnType<typeof setTimeout> | null = null;
  /** Ends a video stream gone silent after it came up: a link that died with no
   *  close, which would leave its last picture standing as live. */
  private liveness: StreamSilenceWatch | null = null;
  /** Frames the current socket sent, and the latest of them drawn, so a frame
   *  that finishes loading after a newer one is not drawn over it. */
  private framesIn = 0;
  private framesDrawn = 0;

  constructor(private readonly owner: StreamOwner) {}

  /** Where frames are painted, as a ref callback. */
  attachCanvas = (canvas: HTMLCanvasElement | null): void => {
    this.canvas = canvas;
  };

  /** The area the frame is shown in changed. The page follows it once it
   *  settles, as a window would, whoever holds it. */
  setViewSize = (size: BrowserFit | null): void => {
    const next = size && size.width > 0 && size.height > 0
      ? { width: Math.round(size.width), height: Math.round(size.height) }
      : null;
    if (next?.width === this.viewSize?.width && next?.height === this.viewSize?.height) return;
    this.viewSize = next;
    if (this.refitTimer !== null) clearTimeout(this.refitTimer);
    this.refitTimer = setTimeout(() => {
      this.refitTimer = null;
      this.fit();
    }, REFIT_MS);
  };

  /** Whether a socket is dialed or open. */
  get dialed(): boolean {
    return this.socket !== null || this.pendingDial !== null;
  }

  /** A new watch tries the loopback and video afresh. Whether this page
   *  decodes video is asked now, to be known by the time an answer is. */
  watched(): void {
    this.localRefused = false;
    this.videoRefused = false;
    void videoSupport();
  }

  /** The watch ended: nothing is asked of the page for it any more. */
  unwatched(): void {
    if (this.refitTimer !== null) clearTimeout(this.refitTimer);
    this.refitTimer = null;
    this.stopFitRetry();
    this.stop();
  }

  show(server: BrowserServer, answer: RunningAnswer): void {
    const local = server.local && !this.localRefused ? answer.local_url : null;
    this.localUrl = local ?? null;
    this.offer = answer.video_url ? { url: answer.url, video: answer.video_url } : null;
    this.videoCameUp = false;
    this.fallback = local ? { url: answer.url, refuses: 'local' } : null;
    this.connect(local ?? answer.url);
  }

  stop(): void {
    this.endSilence();
    this.pendingDial = null;
    this.endFeed();
    const socket = this.socket;
    this.socket = null;
    this.fallback = null;
    if (socket) {
      socket.onmessage = null;
      socket.onclose = null;
      socket.close();
    }
  }

  /** Releases kept for a stream belong to a page this view no longer shows. */
  leave(): void {
    this.stop();
    this.unsentUps = [];
  }

  takeUps(): BrowserInput[] {
    return [...this.unsentUps.splice(0), ...this.allUps()];
  }

  keep(ups: BrowserInput[]): void {
    this.unsentUps.push(...ups);
  }

  /** Release what the person still has down, so nothing stays pressed for the agent. */
  letGo(): void {
    this.sendAll(this.allUps());
  }

  /** The page may be at another viewer's shape, and while this hold lasts the
   *  machine sizes it to this view's alone. */
  held(): void {
    this.fitAgain('held');
  }

  /** Sends what the person does on the page; whether it went to the page. */
  input(input: BrowserInput): boolean {
    const socket = this.socket;
    if (socket?.readyState !== WebSocket.OPEN) {
      // A release still counts: the press it ends reached the page, which keeps
      // it down until told, by the next connection or the hand-back.
      if (input.kind !== 'text' && input.event === 'up' && this.track(input)) this.unsentUps.push(input);
      return false;
    }
    // A release still goes: the press it ends already reached the page.
    if (input.kind === 'mouse' && input.event !== 'up' && this.painted !== socket) return false;
    for (const wire of encodeInput(input)) socket.send(wire);
    this.track(input);
    return true;
  }

  /** Release the keys the person still has down, as the page would see their
   *  hand come off: their key-ups go wherever focus went, never to the page. */
  releaseKeys = (): void => {
    this.sendAll(this.keyUps());
  };

  /** Dials `url`, as the session's reconnection does, or a look's answer: as
   *  video where that answer offers it and this page decodes it. */
  connect(url: string): void {
    this.owner.dialing();
    const video = !this.videoRefused && this.offer?.url === url ? this.offer.video : null;
    const decodes = video === null ? false : videoSupport();
    if (typeof decodes === 'boolean') {
      this.open(url, decodes ? video : null);
      return;
    }
    const dial = {};
    this.pendingDial = dial;
    void decodes.then((yes) => {
      if (this.pendingDial === dial) this.open(url, yes ? video : null);
    });
  }

  /** Opens the stream behind `url`, as video at `video` when given. The
   *  session only ever hears of `url`, which its redial dials again. */
  private open(url: string, video: string | null): void {
    this.pendingDial = null;
    this.endFeed();
    const socket = new WebSocket(video ? videoSocketUrl(video) : streamSocketUrl(url, this.maxFps(url)));
    this.socket = socket;
    this.tab = null;
    // Said again on this socket, or never: the frames' stream does not say it.
    this.owner.update({ pageLoading: false });
    this.framesIn = 0;
    this.framesDrawn = 0;
    if (video) {
      socket.binaryType = 'arraybuffer';
      this.feed = this.feedFor(socket, url);
      this.liveness = watchStreamSilence(VIDEO_BEAT_MS, () => {
        if (socket !== this.socket) return;
        this.stop();
        this.owner.closed(1006, url);
      });
      if (!this.videoCameUp) this.fallback = { url, refuses: 'video' };
    }
    this.endSilence();
    this.silence = setTimeout(() => {
      this.silence = null;
      if (socket !== this.socket) return;
      // Video that names its page and never draws it would hold the last
      // picture for good, and dialing it again finds the same bridge.
      if (video) this.refuseVideo(url);
      else socket.close();
    }, FIRST_MESSAGE_MS);
    socket.onmessage = (event) => {
      if (socket !== this.socket) return;
      this.liveness?.heard();
      this.receive(event.data, url);
    };
    socket.onclose = (event) => {
      if (socket !== this.socket) return;
      const fallback = this.fallback;
      this.fallback = null;
      this.socket = null;
      this.endFeed();
      // The loopback or video refused, or took too long to say anything: the
      // frames through the server, at once and for the rest of this watch.
      if (fallback !== null) {
        if (fallback.refuses === 'local') this.localRefused = true;
        else this.videoRefused = true;
        this.connect(fallback.url);
        return;
      }
      this.owner.closed(event.code, url);
    };
  }

  /** The decoder for video `socket`, whose callbacks act only while it is the
   *  current socket: a frame decoded for an older one is only closed. */
  private feedFor(socket: WebSocket, url: string): VideoFeed {
    return new VideoFeed({
      frame: (frame, pageWidth) => {
        if (socket !== this.socket) return;
        const { displayWidth: width, displayHeight: height } = frame;
        this.drew(socket, this.paint(frame, width, height, pageWidth ?? width));
      },
      askKeyframe: () => {
        if (socket === this.socket && socket.readyState === WebSocket.OPEN) socket.send(KEYFRAME_REQUEST);
      },
      failed: () => { if (socket === this.socket) this.refuseVideo(url); },
    });
  }

  /** Video cannot show this page: the frames show it for the rest of the watch. */
  private refuseVideo(url: string): void {
    this.videoRefused = true;
    this.stop();
    this.connect(url);
  }

  private endFeed(): void {
    this.feed?.close();
    this.feed = null;
    this.liveness?.stop();
    this.liveness = null;
  }

  /** Notes what *input* leaves down; whether it let go of a press the page has. */
  private track(input: BrowserInput): boolean {
    if (input.kind === 'key') {
      if (input.event === 'up') return this.keysDown.delete(input.code || input.key);
      this.keysDown.set(input.code || input.key, input);
    } else if (input.kind === 'mouse') {
      const button = input.button ?? 'left';
      if (input.event === 'up') return this.buttonsDown.delete(button);
      if (input.event === 'down') this.buttonsDown.set(button, input);
      else if (input.event === 'move') {
        for (const [held, down] of this.buttonsDown) this.buttonsDown.set(held, { ...down, x: input.x, y: input.y });
      }
    }
    return false;
  }

  /** The ups of the keys the person has down, which no longer count as down. */
  private keyUps(): BrowserInput[] {
    const ups: BrowserInput[] = [...this.keysDown.values()].map((down) => ({ ...down, event: 'up', modifiers: NO_MODIFIERS }));
    this.keysDown.clear();
    return ups;
  }

  /** The ups of everything the person has down, which no longer counts as down. */
  private allUps(): BrowserInput[] {
    const buttons: BrowserInput[] = [...this.buttonsDown.values()].map((down) => ({ ...down, event: 'up', clickCount: 1, modifiers: NO_MODIFIERS }));
    this.buttonsDown.clear();
    return [...this.keyUps(), ...buttons];
  }

  /** Releases wait for the next connection when this one is down: the presses
   *  they end already reached the page, which keeps them down until told. */
  private sendAll(inputs: BrowserInput[]): void {
    const socket = this.socket;
    if (socket?.readyState !== WebSocket.OPEN) {
      this.unsentUps.push(...inputs);
      return;
    }
    for (const input of inputs) for (const wire of encodeInput(input)) socket.send(wire);
  }

  /** Asks the machine to size the page to this view where the last ask no longer
   *  stands (`FitAsk`), once a stream is up to show it. `retry` asks the same
   *  again; `held` asks afresh, since a take can find the page at another view's
   *  shape, which no ask of this view's undid. */
  private fit(why: 'change' | 'retry' | 'held' = 'change'): void {
    const server = this.owner.watching();
    const size = this.viewSize;
    const socket = this.socket;
    if (!server || !size || !socket || this.owner.getSnapshot().phase !== 'live' || this.refitTimer !== null) return;
    const last = this.lastFit;
    const same = !!last && last.socket === socket && last.tab === this.tab
      && last.size.width === size.width && last.size.height === size.height;
    const again = why !== 'change' || !!last?.due;
    if (same && !again) return;
    const fresh = why === 'held' || last?.due === 'held';
    const ask: FitAsk = { socket, tab: this.tab, size, retries: same && !fresh ? last.retries + 1 : 0 };
    this.lastFit = ask;
    this.stopFitRetry();
    const settle = (answer: BrowserFitAnswer | null) => {
      // An older ask taken can have landed after a newer one, since separate
      // requests reach the machine in either order, and undone it. Its answer
      // means it is applied, so asking again now lands after it.
      const current = this.lastFit;
      if (answer?.size && current && current !== ask
        && (current.size.width !== size.width || current.size.height !== size.height)) {
        this.fitAgain('retry');
        return;
      }
      // Taken, or kept at a size of its own, the ask stands. Left as it was for
      // now, or unanswered: asked again a while later, while it is still what
      // this view last asked, a few times.
      if (answer?.size || answer?.kept || this.lastFit !== ask || ask.retries >= MAX_FIT_RETRIES) return;
      this.fitRetry = setTimeout(() => {
        this.fitRetry = null;
        if (this.lastFit !== ask) return;
        this.fitAgain('retry');
      }, REFIT_AGAIN_MS);
    };
    server.fit(this.owner.holder, size).then(settle, () => settle(null));
  }

  /** Asks again now, or marks the last ask due: a resize still settling, or a
   *  view with no size, would swallow the ask, and may come back on this size. */
  private fitAgain(why: 'retry' | 'held'): void {
    if (this.refitTimer !== null || this.viewSize === null) {
      // A take's stays a take's, so its ask does not spend the old ask's retries.
      if (this.lastFit && this.lastFit.due !== 'held') this.lastFit.due = why;
    } else {
      this.fit(why);
    }
  }

  private stopFitRetry(): void {
    if (this.fitRetry !== null) clearTimeout(this.fitRetry);
    this.fitRetry = null;
  }

  private endSilence(): void {
    if (this.silence !== null) clearTimeout(this.silence);
    this.silence = null;
  }

  /** Frames a second *url*'s stream sends at most: the most when read on the
   *  machine's own loopback. */
  private maxFps(url: string): number {
    return url === this.localUrl ? STREAM_FPS.local : STREAM_FPS.remote;
  }

  private receive(raw: unknown, url: string): void {
    if (this.unsentUps.length > 0) {
      const ups = this.unsentUps;
      this.unsentUps = [];
      this.sendAll(ups);
    }
    if (raw instanceof ArrayBuffer) {
      const chunk = readVideoChunk(raw);
      if (chunk) this.feed?.decode(chunk);
      return;
    }
    const event = readStreamMessage(raw);
    if (event?.kind === 'video') this.feed?.configure(event);
    if (event?.kind === 'unavailable' && this.feed) {
      this.refuseVideo(url);
      return;
    }
    if (event?.kind === 'page') {
      // The engine sizes each tab apart, so one the agent switched to or opened
      // shows at its own size until it is asked.
      if (event.tab !== null) {
        // The first tab a stream names is the one it showed all along, which
        // an ask made before it was named already sized.
        const last = this.lastFit;
        if (this.tab === null && last?.socket === this.socket && last.tab === null) last.tab = event.tab;
        this.tab = event.tab;
      }
      // Live on the page's address, not on a frame: a blank page paints none, and
      // every computer's browser starts on one.
      this.up({
        pageUrl: event.url,
        ...(event.loading === null ? {} : { pageLoading: event.loading }),
        ...(event.tabs === null ? {} : { tabs: event.tabs }),
        ...(event.closedForRoom === null ? {} : { closedForRoom: event.closedForRoom }),
      });
      // The page takes the view's shape as soon as a stream is up to show it, a
      // browser that just opened being at the agent's size.
      this.fit();
    }
    if (event?.kind === 'frame' && this.socket) this.paintFrame(event, this.socket);
  }

  /** The stream is up once it names its page or a frame decodes: a frame that
   *  does not decode leaves the first-message deadline running. A video socket
   *  is up only once a picture decodes on it, every socket of the watch alike,
   *  since the bridge names the page before it has a tab it can read, and may
   *  never have one; until then its deadline, and the frames behind it, stand,
   *  and what it says of the page is kept without calling the view live. */
  private up(patch: Partial<BrowserViewState>, pictured = false): void {
    if (this.feed && !pictured) {
      this.owner.update(patch);
      return;
    }
    this.endSilence();
    this.fallback = null;
    if (this.feed) this.videoCameUp = true;
    this.owner.up(patch);
  }

  /** A frame decodes after its socket may have closed, so it paints, and is
   * acknowledged, only on the connection it came on. Several load at once,
   * since the bridge sends a few ahead of the acks, and may finish in any
   * order: one older than the frame on screen is only acknowledged. */
  private paintFrame(frame: FrameEvent, socket: WebSocket): void {
    const ack = () => {
      if (frame.ack !== null && socket.readyState === WebSocket.OPEN) socket.send(frame.ack);
    };
    this.framesIn += 1;
    const order = this.framesIn;
    const image = new Image();
    image.onload = () => {
      if (this.socket !== socket) return;
      if (order > this.framesDrawn) {
        this.framesDrawn = order;
        const { naturalWidth: width, naturalHeight: height } = image;
        this.drew(socket, this.paint(image, width, height, frame.pageWidth ?? width));
      }
      ack();
    };
    image.onerror = ack;
    image.src = `data:image/jpeg;base64,${frame.jpegBase64}`;
  }

  /** `socket`'s picture is on screen: pointing at it lands where the person
   *  sees, and the stream is up. */
  private drew(socket: WebSocket, geometry: FrameGeometry): void {
    this.painted = socket;
    this.up({ frame: geometry }, true);
    this.fit();
  }

  /** Draws a picture and returns its geometry, the same object while it is unchanged. */
  private paint(source: CanvasImageSource, width: number, height: number, pageWidth: number): FrameGeometry {
    const shown = this.owner.getSnapshot().frame;
    const geometry = shown?.width === width && shown.height === height && shown.pageWidth === pageWidth
      ? shown
      : { width, height, pageWidth };
    const canvas = this.canvas;
    if (canvas) {
      if (canvas.width !== width) canvas.width = width;
      if (canvas.height !== height) canvas.height = height;
      canvas.getContext('2d')?.drawImage(source, 0, 0);
    }
    return geometry;
  }
}
