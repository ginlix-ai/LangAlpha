/**
 * The viewer's whole contract with whatever serves the browser's stream: frames
 * and the page's address coming in, mouse, keys and text going out, and the command
 * that shows the agent driving it. Everything else in the panel speaks these types,
 * which say what the reader did as the DOM says it, so this file is all a different
 * engine would change. Below them is what `agent-browser` serves and runs.
 */

export interface FrameEvent {
  kind: 'frame';
  jpegBase64: string;
  /** The page's width, the space input coordinates are in; null when unsaid. */
  pageWidth: number | null;
  /** What tells the stream this frame was shown, so it sends the next. */
  ack: string | null;
}

export interface PageEvent {
  kind: 'page';
  /** The tab showing, which the engine sizes apart from the others; null when unsaid. */
  tab: string | null;
  /** What the stream said of the page, each only when it said it. */
  said: PageSaid;
}

export interface PageSaid {
  pageUrl?: string | null;
  /** The tab showing is loading a page, as Chrome's spinner would say; the
   *  engine's own stream never says. */
  pageLoading?: boolean;
  /** Every tab the browser has open, in the order they opened. */
  tabs?: BrowserTab[];
  /** How many tabs the computer closed to leave room for new ones while this
   *  browser was open; the engine's own stream never says. */
  closedForRoom?: number;
}

/** One of the browser's tabs, which the panel shows one at a time. */
export interface BrowserTab {
  /** Its DevTools target, which a switch or a close names. */
  id: string;
  url: string;
  title: string;
  /** The one the panel shows. */
  active: boolean;
  /** Its page is loading, or it is still opening onto one. */
  loading: boolean;
}

/** A new encoding starts on the video stream: at its start, and whenever the
 *  page is resized or another tab shows. Its decoder is configured from this. */
export interface VideoEvent {
  kind: 'video';
  codec: string;
  /** The encoded picture's size. */
  width: number;
  height: number;
  /** The page's width, the space input coordinates are in; null when unsaid. */
  pageWidth: number | null;
}

/** This browser cannot be watched as video: the frames on the stream's own
 *  address show it instead. */
export interface UnavailableEvent {
  kind: 'unavailable';
}

export type StreamEvent = FrameEvent | PageEvent | VideoEvent | UnavailableEvent;

/** One H.264 access unit off the video stream, in Annex B, a keyframe carrying
 *  its SPS and PPS, so the decoder needs no description. */
export interface VideoChunk {
  key: boolean;
  /** When the machine captured it. */
  timestampUs: number;
  data: Uint8Array;
}

export interface Modifiers {
  alt: boolean;
  ctrl: boolean;
  meta: boolean;
  shift: boolean;
}

export type MouseButton = 'left' | 'middle' | 'right';

export type BrowserInput =
  | {
    kind: 'mouse';
    event: 'move' | 'down' | 'up' | 'wheel';
    x: number;
    y: number;
    /** The button pressed, released, or held through a move; none when absent. */
    button?: MouseButton;
    clickCount?: number;
    deltaX?: number;
    deltaY?: number;
    modifiers: Modifiers;
  }
  | {
    kind: 'key';
    event: 'down' | 'up';
    key: string;
    code: string;
    keyCode: number;
    modifiers: Modifiers;
  }
  | { kind: 'text'; text: string };

/** A key or mouse button the person still had down when they handed the page
 *  back and the stream could not deliver its release: the machine lets go of it
 *  before the hold ends, so nothing stays pressed for the agent. */
export type BrowserRelease = { key: string } | { button: MouseButton; x: number; y: number };

/** The machine takes no more than this many with one hand-back. */
export const MAX_RELEASES = 16;

/** The release *input* asks the machine for, or null for one that lets go of nothing. */
export function releaseOf(input: BrowserInput): BrowserRelease | null {
  if (input.kind === 'key' && input.event === 'up') return { key: input.key };
  if (input.kind === 'mouse' && input.event === 'up' && input.button) {
    return { button: input.button, x: Math.max(0, input.x), y: Math.max(0, input.y) };
  }
  return null;
}

/** Frames a second the stream sends at most. A computer draws and encodes the
 *  standard view at Chrome's 60 on its own loopback, at the same CPU whatever
 *  the cap, so the cap only spends the viewer's link: a page redrawn every frame
 *  sends about 27 Mbps at 30, one at rest almost nothing. A view on the machine
 *  itself reads the loopback and gets all of Chrome's. With one frame in flight
 *  the round trip paces a far viewer below these. */
export const STREAM_FPS = { remote: 30, local: 60 } as const;
const MOUSE_EVENTS = { move: 'mouseMoved', down: 'mousePressed', up: 'mouseReleased', wheel: 'mouseWheel' } as const;
const KEY_EVENTS = { down: 'keyDown', up: 'keyUp' } as const;

/** The agent drives the browser from its shell, so a command naming the CLI is the only sign there is. */
const BROWSER_COMMAND = /(^|[\s;&|(])agent-browser(\s|$)/;

export function drivesBrowser(command: string): boolean {
  return BROWSER_COMMAND.test(command);
}

/** What the agent is doing on the page, as the caption under the view says it. */
export type BrowserDoingKey =
  | 'opening' | 'clicking' | 'clickingNamed' | 'typing' | 'pressing' | 'scrolling' | 'reading'
  | 'screenshot' | 'waiting' | 'script' | 'back' | 'forward' | 'reloading' | 'tabs' | 'pointing'
  | 'choosing' | 'uploading' | 'downloading' | 'closing' | 'using';

export interface BrowserDoing {
  key: BrowserDoingKey;
  /** The site opened, the key pressed or the words clicked, where the command names one. */
  detail: string | null;
}

const VERBS: Record<string, BrowserDoingKey> = {
  open: 'opening', goto: 'opening', navigate: 'opening',
  click: 'clicking', dblclick: 'clicking',
  fill: 'typing', type: 'typing', keyboard: 'typing',
  press: 'pressing', key: 'pressing',
  scroll: 'scrolling', scrollintoview: 'scrolling',
  snapshot: 'reading', get: 'reading', is: 'reading',
  screenshot: 'screenshot', pdf: 'screenshot',
  wait: 'waiting', eval: 'script',
  back: 'back', forward: 'forward', reload: 'reloading',
  tab: 'tabs', hover: 'pointing', mouse: 'pointing',
  select: 'choosing', check: 'choosing', uncheck: 'choosing',
  upload: 'uploading', download: 'downloading', close: 'closing',
};
const MAX_DETAIL = 40;

/** The words of the first browser command, quotes taken off, as a shell splits them. */
function browserWords(command: string): string[] | null {
  const match = BROWSER_COMMAND.exec(command);
  if (!match) return null;
  const rest = command.slice(match.index + match[0].length);
  const words: string[] = [];
  const word = /"((?:[^"\\]|\\.)*)"|'([^']*)'|([^\s;&|]+)|([;&|])/g;
  for (let m = word.exec(rest); m; m = word.exec(rest)) {
    if (m[4]) break;
    words.push(m[1] ?? m[2] ?? m[3]);
  }
  return words;
}

function shortened(text: string): string {
  return text.length > MAX_DETAIL ? `${text.slice(0, MAX_DETAIL - 1)}…` : text;
}

function siteOf(address: string | undefined): string | null {
  if (!address) return null;
  try {
    return new URL(/^[a-z][a-z\d+.-]*:/i.test(address) ? address : `https://${address}`).host || null;
  } catch {
    return null;
  }
}

/** Null for a command that does not run the browser CLI. */
export function describeBrowserCommand(command: string): BrowserDoing | null {
  const words = browserWords(command)?.filter((w) => !w.startsWith('-'));
  if (!words) return null;
  const [verb, ...args] = words;
  if (verb === 'find') {
    // `find <by> <value> <action>`: the words a click lands on are worth saying.
    const action = args[2];
    if (action === 'click' || action === 'dblclick') return { key: 'clickingNamed', detail: args[1] ? shortened(args[1]) : null };
    if (action === 'fill' || action === 'type') return { key: 'typing', detail: null };
    return { key: 'reading', detail: null };
  }
  const key = (verb && VERBS[verb.toLowerCase()]) || 'using';
  if (key === 'opening') {
    const site = siteOf(args[0]);
    return site ? { key, detail: site } : { key: 'using', detail: null };
  }
  if (key === 'pressing') return args[0] ? { key, detail: shortened(args[0]) } : { key: 'using', detail: null };
  return { key, detail: null };
}

export function streamSocketUrl(viewUrl: string, maxFps: number = STREAM_FPS.remote): string {
  const url = new URL(viewUrl);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  url.searchParams.set('pacing', 'ack');
  url.searchParams.set('maxFps', String(maxFps));
  return url.toString();
}

/** The codec this page is checked for before it asks for video. The stream
 *  names the one it encodes in each `video` message, which the decoder takes. */
export const VIDEO_CODEC = 'avc1.42E033';

/** How often the video stream beats while a page at rest sends nothing else
 *  (the bridge's `VIDEO_BEAT_S`): three missed, and its link is taken for dead. */
export const VIDEO_BEAT_MS = 10_000;

/** The video stream's socket address. It paces itself, so it takes no frame
 *  rate and no acks. */
export function videoSocketUrl(videoUrl: string): string {
  const url = new URL(videoUrl);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  return url.toString();
}

/** Asks the video stream to start again from a keyframe. */
export const KEYFRAME_REQUEST = JSON.stringify({ type: 'keyframe' });

/** A flags byte (keyframe at bit 0) and the capture time, then the access unit. */
const CHUNK_HEADER_BYTES = 9;
const KEYFRAME_FLAG = 0x01;

/** A binary message off the video stream, or null for one too short to carry a picture. */
export function readVideoChunk(raw: ArrayBuffer): VideoChunk | null {
  if (raw.byteLength <= CHUNK_HEADER_BYTES) return null;
  const view = new DataView(raw);
  return {
    key: (view.getUint8(0) & KEYFRAME_FLAG) !== 0,
    // Microseconds since the epoch need 51 bits, which a double holds exactly.
    timestampUs: Number(view.getBigUint64(1)),
    data: new Uint8Array(raw, CHUNK_HEADER_BYTES),
  };
}

function positive(value: unknown): number | null {
  return typeof value === 'number' && value > 0 ? value : null;
}

function readTabs(tabs: unknown, closedForRoom: unknown): PageEvent | null {
  if (!Array.isArray(tabs)) return null;
  // A list that marks its tabs and marks none shown says no tab is: the one a
  // click opened gave up on its page. Only a list that marks none takes its first.
  const marked = tabs.some((tab) => typeof (tab as { active?: unknown })?.active === 'boolean');
  const active = (tabs.find((tab) => (tab as { active?: unknown })?.active === true) ?? (marked ? undefined : tabs[0])) as
    | { url?: unknown; targetId?: unknown; tabId?: unknown; loading?: unknown }
    | undefined;
  // The target outlives a tab's short name, which the engine gives again once
  // that tab closes.
  const tab = active?.targetId ?? active?.tabId;
  const said: PageSaid = {
    tabs: tabs.flatMap((tab: { targetId?: unknown; url?: unknown; title?: unknown; active?: unknown; loading?: unknown } | null) =>
      typeof tab?.targetId === 'string'
        ? [{
            id: tab.targetId,
            url: typeof tab.url === 'string' ? tab.url : '',
            title: typeof tab.title === 'string' ? tab.title : '',
            active: tab === active,
            loading: tab.loading === true,
          }]
        : []),
  };
  // A tab a click just opened is on no page yet, which says nothing of where
  // it goes: read as a blank tab, it would show the start page until it commits.
  const opening = active?.loading === true && active.url === '';
  if (active && !opening) said.pageUrl = typeof active.url === 'string' ? active.url : null;
  if (typeof active?.loading === 'boolean') said.pageLoading = active.loading;
  // No tab shown is none loading, or the bar would stay for the one given up on.
  else if (marked && !active) said.pageLoading = false;
  if (typeof closedForRoom === 'number' && Number.isInteger(closedForRoom) && closedForRoom >= 0) said.closedForRoom = closedForRoom;
  return { kind: 'page', tab: typeof tab === 'string' ? tab : null, said };
}

/** A message off the stream, or null for one the viewer has no use for. */
export function readStreamMessage(raw: unknown): StreamEvent | null {
  let message: {
    type?: unknown; seq?: unknown; data?: unknown; metadata?: { deviceWidth?: unknown } | null; tabs?: unknown; url?: unknown; closedForRoom?: unknown;
    codec?: unknown; width?: unknown; height?: unknown; pageWidth?: unknown;
  };
  try {
    message = JSON.parse(String(raw));
  } catch {
    return null;
  }
  if (message.type === 'tabs') return readTabs(message.tabs, message.closedForRoom);
  // The showing tab went to another page: the engine names its tabs only after
  // a command, so a person following a link there is known by this alone.
  if (message.type === 'url') return typeof message.url === 'string' ? { kind: 'page', tab: null, said: { pageUrl: message.url } } : null;
  if (message.type === 'video') {
    const width = positive(message.width);
    const height = positive(message.height);
    if (typeof message.codec !== 'string' || !message.codec || width === null || height === null) return null;
    return { kind: 'video', codec: message.codec, width, height, pageWidth: positive(message.pageWidth) };
  }
  if (message.type === 'unavailable') return { kind: 'unavailable' };
  if (message.type !== 'frame' || typeof message.data !== 'string') return null;
  return {
    kind: 'frame',
    jpegBase64: message.data,
    pageWidth: positive(message.metadata?.deviceWidth),
    ack: typeof message.seq === 'number' ? JSON.stringify({ type: 'ack', seq: message.seq }) : null,
  };
}

/** The CDP bitfield. */
function modifierBits({ alt, ctrl, meta, shift }: Modifiers): number {
  return (alt ? 1 : 0) | (ctrl ? 2 : 0) | (meta ? 4 : 0) | (shift ? 8 : 0);
}

/** What a key down types: a printable key its character and Enter a return, a
 *  shortcut nothing. Chrome types only what a key event carries as text. */
function keyText({ event, key, modifiers }: Extract<BrowserInput, { kind: 'key' }>): string | undefined {
  if (event !== 'down' || modifiers.ctrl || modifiers.meta) return undefined;
  if (key.length === 1) return key;
  return key === 'Enter' ? '\r' : undefined;
}

/** The messages one input takes. */
export function encodeInput(input: BrowserInput): string[] {
  if (input.kind === 'text') {
    // A message a character: Chrome refuses a char event longer than three UTF-16
    // units and the stream drops it without a word, so a paste sent whole never
    // arrives. Iterating by code point keeps an emoji's two units together.
    return Array.from(input.text.replace(/\r\n?/g, '\n'), (text) => (
      JSON.stringify({ type: 'input_keyboard', eventType: 'char', text })
    ));
  }
  if (input.kind === 'key') {
    return [JSON.stringify({
      type: 'input_keyboard',
      eventType: KEY_EVENTS[input.event],
      key: input.key,
      code: input.code,
      // The virtual key code is what makes Enter and Backspace act.
      windowsVirtualKeyCode: input.keyCode,
      modifiers: modifierBits(input.modifiers),
      text: keyText(input),
    })];
  }
  return [JSON.stringify({
    type: 'input_mouse',
    eventType: MOUSE_EVENTS[input.event],
    x: input.x,
    y: input.y,
    button: input.button ?? 'none',
    clickCount: input.clickCount,
    deltaX: input.deltaX,
    deltaY: input.deltaY,
    modifiers: modifierBits(input.modifiers),
  })];
}
