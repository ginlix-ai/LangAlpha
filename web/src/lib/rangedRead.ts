import { api, ApiError, type RequestConfig } from '@/api/client';
import { FileChangedError, markStale, parseContentRange, type RangedFile, type Span } from './rangedFile';

// Apart from rangedFile.ts, which holds the file's shape and stays free of the
// API client, so the PDF viewer's range code and its tests do not load it.

/** The opening request's size. A file that fits arrives whole, in the one request it always took. */
const FIRST_SLICE_BYTES = 4 * 1024 * 1024;
/** The wait before each retry of a slice that failed in transit or on a server error. */
const SLICE_RETRY_MS = [500, 2000];
/**
 * How long a later slice may go without a byte. pdf.js puts no deadline on a
 * range, so a connection that stalls without closing would hold the page, and
 * its request slot, for good. A bound on silence rather than on the whole
 * answer leaves a slow link, sharing itself among six slices, to finish; this
 * long covers the server's own 10 s read plus a cold worker taking the request.
 */
const SLICE_IDLE_MS = 30_000;

/**
 * The route's 503 for a file that changed while it was read, as one an agent
 * is still writing does. The client hands an error body back in the type the
 * request asked for, so a range's arrives as bytes.
 */
function isFileChangedRefusal(err: unknown): boolean {
  const body = err instanceof ApiError && err.status === 503 ? err.response?.data : undefined;
  if (!(body instanceof ArrayBuffer)) return false;
  try {
    const { detail } = JSON.parse(new TextDecoder().decode(body)) as { detail?: { code?: unknown } };
    return detail?.code === 'file_changed';
  } catch {
    return false;
  }
}

type Slice = NonNullable<ReturnType<typeof parseContentRange>> & { bytes: Uint8Array };

/** Longer than any part's headers. */
const PART_HEAD_BYTES = 1024;

/**
 * The slices of a `multipart/byteranges` body, each found by the length the
 * one before it gives and held to the boundary there; none where the body does
 * not read as one to its end.
 */
function slicesOf(body: Uint8Array, contentType = ''): Slice[] {
  const boundary = /boundary="?([^";]+)/i.exec(contentType)?.[1];
  const delimiter = `\r\n--${boundary}`;
  const slices: Slice[] = [];
  for (let at = 0; boundary;) {
    // One character a byte, so an index into the text is one into the body.
    const text = String.fromCharCode(...body.subarray(at, at + PART_HEAD_BYTES));
    if (text === `${delimiter}--\r\n`) return slices;
    const end = text.indexOf('\r\n\r\n');
    const range = parseContentRange(/^content-range:(.*)$/im.exec(text.slice(0, end))?.[1]);
    if (!text.startsWith(`${delimiter}\r\n`) || end < 0 || !range) break;
    const from = at + end + 4;
    at = from + range.last - range.first + 1;
    slices.push({ ...range, bytes: body.slice(from, at) });
  }
  return [];
}

async function withRetry<T>(request: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await request();
    } catch (err) {
      // A 4xx, an abort and a file that changed under the read are answers;
      // only a dropped request or another 5xx is worth asking again.
      const transient = err instanceof ApiError && err.name !== 'CanceledError'
        && (err.status === undefined || err.status >= 500) && !isFileChangedRefusal(err);
      if (!transient || attempt >= SLICE_RETRY_MS.length || signal?.aborted) throw err;
      await new Promise((resolve) => setTimeout(resolve, SLICE_RETRY_MS[attempt]));
    }
  }
}

/**
 * What opening a file by range found: the whole file in the first answer,
 * a file to read on by range, or `whole` where a range cannot serve it and
 * the caller reads it in one request. `headers` are the first answer's, for
 * whatever the caller reads off them.
 */
export type RangedOpen =
  | { kind: 'bytes'; buffer: ArrayBuffer; headers: Record<string, string> }
  | { kind: 'ranged'; file: RangedFile; headers: Record<string, string> }
  | { kind: 'whole' };

const WHOLE: RangedOpen = { kind: 'whole' };

/**
 * Open the bytes a GET of `url` answers from their first slice, by range,
 * which any route honouring `Range` with an `ETag` serves (a workspace file,
 * a Drive file).
 */
export async function openRangedRead(
  url: string,
  params: Record<string, string | number | boolean>,
): Promise<RangedOpen> {
  const slice = (first: number, last: number, config: RequestConfig = {}) =>
    api.get(url, {
      ...config,
      params: { ...params, ...config.params },
      headers: { Range: `bytes=${first}-${last}` },
      responseType: 'arraybuffer',
      // A browser holding the whole file from a plain download would make
      // this request conditional, and the server answers a conditional range
      // with the whole file.
      cache: 'no-store',
    });

  let head: Awaited<ReturnType<typeof slice>>;
  try {
    // No deadline, as the whole download this replaces had none, and a 200
    // with the whole file is an answer it takes.
    head = await withRetry(() => slice(0, FIRST_SLICE_BYTES - 1));
  } catch (err) {
    // An empty file has no first byte for a range to start at, and one that
    // changes as it is read has no version for slices to keep to: a plain
    // download takes either as it stands.
    if ((err instanceof ApiError && err.status === 416) || isFileChangedRefusal(err)) return WHOLE;
    throw err;
  }
  const { headers } = head;
  if (head.status !== 206) return { kind: 'bytes', buffer: head.data as ArrayBuffer, headers };
  const bytes = head.data as ArrayBuffer;
  const opened = parseContentRange(head.headers['content-range']);
  // Answered by range but not described (a header the deploy does not
  // expose), or described as other bytes than arrived, so there is no length
  // to read on from: read it again whole.
  if (!opened || opened.first !== 0 || bytes.byteLength !== opened.last + 1) return WHOLE;
  if (opened.last + 1 === opened.total) return { kind: 'bytes', buffer: bytes, headers };
  // With no version to hold the slices to, a change between two would go unseen.
  const etag = headers.etag;
  if (!etag) return WHOLE;

  const length = opened.total;
  // A slice answered whole cannot be held to the version that opened, so its
  // body, the entire file, is never read: it comes back empty and the checks
  // below have the file opened again.
  const later: RequestConfig = { idleTimeout: SLICE_IDLE_MS, expectStatus: 206 };
  const readSpan = async ([begin, end]: Span, signal?: AbortSignal) => {
    const out = new Uint8Array(end - begin);
    // The server caps one answer, so a short one is asked again from where it stopped.
    for (let at = begin; at < end;) {
      const part = await withRetry(() => slice(at, end - 1, { ...later, signal }), signal).catch((err: unknown) => {
        // The offset lay inside the version that opened, so the file has since
        // shrunk or gone, and reading it again says which.
        throw err instanceof ApiError && (err.status === 416 || err.status === 404) ? new FileChangedError() : err;
      });
      const got = part.status === 206 ? parseContentRange(part.headers['content-range']) : null;
      if (!got || got.first !== at || got.total !== length || part.headers.etag !== etag) {
        throw new FileChangedError();
      }
      const body = part.data as ArrayBuffer;
      if (body.byteLength !== got.last - got.first + 1) throw new Error('A file slice arrived incomplete');
      const take = Math.min(body.byteLength, end - at);
      out.set(new Uint8Array(body, 0, take), at - begin);
      at += take;
    }
    return out;
  };
  // A parameter beside the first span's range, since firewalls refuse a `Range`
  // of more than a few, and a server that does not know it answers that range.
  // Asked once, and only what names another version is the file changing: any
  // other answer may be to the grouping, so each span is then asked for alone.
  const readSpans = async (spans: Span[], signal?: AbortSignal) => {
    const slices = spans.map(([begin, end]) => `${begin}-${end - 1}`).join(',');
    const [first] = spans;
    const answer = await slice(first[0], first[1] - 1, { ...later, signal, params: { slices } });
    if (answer.status !== 206) throw new Error('Several slices were not answered as slices');
    const version = answer.headers.etag;
    // One dropped or weakened on the way names no version, so the bytes cannot
    // be kept, and a span asked for alone may still carry its own.
    if (!version || version.startsWith('W/')) throw new Error('Several slices came without their version');
    if (version !== etag) throw new FileChangedError();
    const body = new Uint8Array(answer.data as ArrayBuffer);
    const alone = parseContentRange(answer.headers['content-range']);
    const got = alone ? [{ ...alone, bytes: body }] : slicesOf(body, answer.headers['content-type']);
    if (got.some(({ total }) => total !== length)) throw new FileChangedError();
    const whole = got.length === (alone ? 1 : spans.length) && got.every(({ first: at, last, bytes: read }, i) => (
      at === spans[i][0] && last === spans[i][1] - 1 && read.byteLength === last - at + 1
    ));
    if (!whole) throw new Error('A file slice arrived incomplete');
    return got.map((part) => part.bytes);
  };
  const file: RangedFile = {
    length,
    etag,
    initial: new Uint8Array(bytes),
    read: async (spans, signal) => {
      try {
        return spans.length === 1 ? [await readSpan(spans[0], signal)] : await readSpans(spans, signal);
      } catch (err) {
        // The route's own refusal says the version moved while it read.
        const failure = isFileChangedRefusal(err) ? new FileChangedError() : err;
        if (failure instanceof FileChangedError) markStale(file);
        throw failure;
      }
    },
  };
  return { kind: 'ranged', file, headers };
}
