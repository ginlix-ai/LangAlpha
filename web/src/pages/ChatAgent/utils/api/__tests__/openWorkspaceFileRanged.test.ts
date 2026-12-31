// @vitest-environment node
/**
 * The ranged reader against a stand-in for the download route's contract: one
 * `bytes=a-b` range answered with a 206 of at most `cap` bytes, the version in
 * the ETag, and a 416 past the end. A server that ignores Range sends a 200.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import type { Mock } from 'vitest';

vi.mock('@/api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/client')>();
  return { ...actual, api: { get: vi.fn() } };
});
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('@/lib/authToken', () => ({
  authGeneration: vi.fn(() => 0),
  bearerTokenOf: vi.fn(() => null),
  getAccessToken: vi.fn(async () => null),
  refreshAccessToken: vi.fn(async () => null),
}));

import { api, ApiError, type RequestConfig } from '@/api/client';
import { FileChangedError, isStale, type RangedFile, type Span } from '@/lib/rangedFile';
import { openWorkspaceFileRanged } from '../files';

const mockGet = api.get as unknown as Mock;
const MIB = 1024 * 1024;

interface Server {
  bytes: Uint8Array;
  /** Null sends no ETag. */
  etag: string | null;
  honor: boolean;
  exposeRange: boolean;
  cap: number;
  /** Bytes each partial answer arrives short of what its Content-Range says. */
  short: number;
  /** Failures to answer before serving, oldest first. */
  failures: ApiError[];
  ranges: (string | undefined)[];
  /** Answers `slices` with a part for each; off, as a server that does not know the parameter. */
  groups: boolean;
  slices: string[];
}

function fileOf(length: number): Uint8Array {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = (i * 31 + (i >> 11)) & 0xff;
  return out;
}

function statusError(status: number, headers: Record<string, string> = {}) {
  return new ApiError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', { status, statusText: '', data: {}, headers });
}

/**
 * What the real client rejects a range request with, given what fetch does.
 * Its error body comes back in the type the request asked for, so a range's
 * is bytes, not the JSON `statusError` fakes.
 */
async function clientFailure(
  fetchImpl: (url: string, init: RequestInit) => Promise<Response>,
  config: RequestConfig = {},
): Promise<ApiError> {
  const { api: real } = await vi.importActual<typeof import('@/api/client')>('@/api/client');
  vi.stubGlobal('fetch', fetchImpl);
  try {
    await real.get('/download', { ...config, responseType: 'arraybuffer' });
  } catch (err) {
    return err as ApiError;
  } finally {
    vi.unstubAllGlobals();
  }
  throw new Error('expected the request to fail');
}

const refusal = (status: number, body: unknown) =>
  clientFailure(async () => new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json', 'retry-after': '1' },
  }));
const FILE_CHANGED = { detail: { code: 'file_changed', message: 'File changed while it was read' } };

/** A request the real client gave up on when its answer went silent. Real timers: fake ones would never fire it. */
const wentSilent = () =>
  clientFailure((_url, init) => new Promise((_resolve, reject) => {
    init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
  }), { idleTimeout: 1 });

/** As the server frames it (`src/server/utils/file_slices.py`). */
function multipart({ bytes }: Server, slices: string): ArrayBuffer {
  const parts = slices.split(',').flatMap((slice) => {
    const [first, last] = slice.split('-').map(Number);
    return [
      Buffer.from(`\r\n--b\r\nContent-Type: application/pdf\r\nContent-Range: bytes ${first}-${last}/${bytes.length}\r\n\r\n`),
      bytes.subarray(first, last + 1),
    ];
  });
  return new Uint8Array(Buffer.concat([...parts, Buffer.from('\r\n--b--\r\n')])).buffer;
}

const readOne = async (file: RangedFile, begin: number, end: number) => (await file.read([[begin, end]]))[0];

function serve(length: number, overrides: Partial<Server> = {}): Server {
  const server: Server = {
    bytes: fileOf(length), etag: '"v1"', honor: true, exposeRange: true, cap: 8 * MIB, short: 0, failures: [], ranges: [],
    groups: true, slices: [],
    ...overrides,
  };
  mockGet.mockImplementation(async (_url: string, config: RequestConfig) => {
    const range = config.headers?.Range;
    server.ranges.push(range);
    const failure = server.failures.shift();
    if (failure) throw failure;
    const total = server.bytes.length;
    const match = range && /^bytes=(\d+)-(\d+)$/.exec(range);
    if (!server.honor || !match) {
      // As the client does, it leaves the body of a status the call did not expect unread.
      const read = config.expectStatus === undefined || config.expectStatus === 200;
      return { status: 200, data: read ? server.bytes.slice().buffer : null, headers: {} };
    }
    const first = Number(match[1]);
    if (first >= total) throw statusError(416, { 'content-range': `bytes */${total}` });
    const last = Math.min(Number(match[2]), total - 1, first + server.cap - 1);
    const headers: Record<string, string> = {};
    if (server.etag !== null) headers.etag = server.etag;
    const slices = (config.params as Record<string, string>).slices;
    if (slices) server.slices.push(slices);
    if (slices && server.groups) {
      return { status: 206, data: multipart(server, slices), headers: { ...headers, 'content-type': 'multipart/byteranges; boundary=b' } };
    }
    if (server.exposeRange) headers['content-range'] = `bytes ${first}-${last}/${total}`;
    return { status: 206, data: server.bytes.slice(first, last + 1 - server.short).buffer, headers };
  });
  return server;
}

/** Byte equality; the matcher's element-by-element walk is far too slow at MiBs. */
function same(actual: ArrayBuffer | Uint8Array, expected: Uint8Array) {
  const bytes = actual instanceof Uint8Array ? actual : new Uint8Array(actual);
  expect(bytes.byteLength).toBe(expected.byteLength);
  expect(Buffer.from(bytes).equals(Buffer.from(expected))).toBe(true);
}

async function openRanged(): Promise<RangedFile> {
  const opened = await openWorkspaceFileRanged('ws-1', 'reports/big.pdf');
  if (!('ranged' in opened)) throw new Error('expected a ranged file');
  return opened.ranged;
}

async function openWhole(): Promise<ArrayBuffer> {
  const opened = await openWorkspaceFileRanged('ws-1', 'a.pdf');
  if (!('buffer' in opened)) throw new Error('expected the whole file');
  return opened.buffer;
}

beforeEach(() => {
  mockGet.mockReset();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('openWorkspaceFileRanged', () => {
  it('returns a file that fits in the opening slice as bytes, from the one request', async () => {
    const server = serve(300_000);
    same(await openWhole(), server.bytes);
    expect(server.ranges).toEqual(['bytes=0-4194303']);
  });

  it('returns the whole body when the server ignores the range', async () => {
    const server = serve(6 * MIB, { honor: false });
    same(await openWhole(), server.bytes);
    expect(server.ranges).toHaveLength(1);
  });

  it('reads an empty file whole, since a range has no first byte to start at', async () => {
    const server = serve(0);
    expect((await openWhole()).byteLength).toBe(0);
    expect(server.ranges).toEqual(['bytes=0-4194303', undefined]);
  });

  it('reads the file whole when a partial answer does not say where it sits', async () => {
    const server = serve(6 * MIB, { exposeRange: false });
    same(await openWhole(), server.bytes);
    expect(server.ranges).toEqual(['bytes=0-4194303', undefined]);
  });

  it('reads the file whole when a partial answer names no version to hold the slices to', async () => {
    const server = serve(6 * MIB, { etag: null });
    same(await openWhole(), server.bytes);
    expect(server.ranges).toEqual(['bytes=0-4194303', undefined]);
  });

  it('reads the file whole when the opening answer is not the bytes it says it is', async () => {
    const server = serve(6 * MIB, { short: 1 });
    same(await openWhole(), server.bytes);
    expect(server.ranges).toEqual(['bytes=0-4194303', undefined]);
  });

  it('returns a file of exactly the opening slice as bytes, and one byte more as a ranged file', async () => {
    const fits = serve(4 * MIB);
    same(await openWhole(), fits.bytes);
    serve(4 * MIB + 1);
    expect((await openRanged()).length).toBe(4 * MIB + 1);
  });

  it('retries the opening request lost in transit or to a server error', async () => {
    vi.useFakeTimers();
    const server = serve(6 * MIB);
    server.failures.push(new ApiError('Network Error', 'ERR_NETWORK'), statusError(503));
    const opening = openRanged();
    await vi.advanceTimersByTimeAsync(2500);
    expect((await opening).length).toBe(6 * MIB);
    expect(server.ranges).toEqual(['bytes=0-4194303', 'bytes=0-4194303', 'bytes=0-4194303']);
  });

  it('asks past the browser cache for every range', async () => {
    serve(6 * MIB);
    const file = await openRanged();
    await readOne(file, 5 * MIB, 5 * MIB + 10);
    expect(mockGet).toHaveBeenCalledTimes(2);
    for (const [, config] of mockGet.mock.calls) expect(config).toMatchObject({ cache: 'no-store' });
  });

  it('opens a larger file from its first slice and reads any span on request', async () => {
    const server = serve(6 * MIB + 123, { etag: '"6291579-1791343164.8"' });
    const file = await openRanged();
    expect(file.length).toBe(6 * MIB + 123);
    expect(file.etag).toBe('"6291579-1791343164.8"');
    same(file.initial, server.bytes.subarray(0, 4 * MIB));

    const span = await readOne(file, 5 * MIB, 5 * MIB + 65_536);
    same(span, server.bytes.subarray(5 * MIB, 5 * MIB + 65_536));
    expect(server.ranges.at(-1)).toBe(`bytes=${5 * MIB}-${5 * MIB + 65_535}`);
  });

  it('asks again from where a capped answer stopped', async () => {
    const server = serve(6 * MIB, { cap: MIB });
    const file = await openRanged();
    const before = server.ranges.length;
    const span = await readOne(file, MIB / 2, 3 * MIB);
    same(span, server.bytes.subarray(MIB / 2, 3 * MIB));
    expect(server.ranges.slice(before)).toEqual([
      `bytes=${MIB / 2}-${3 * MIB - 1}`,
      `bytes=${MIB / 2 + MIB}-${3 * MIB - 1}`,
      `bytes=${MIB / 2 + 2 * MIB}-${3 * MIB - 1}`,
    ]);
  });

  it('throws FileChangedError for a slice of another version', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.etag = '"v2"';
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
  });

  it('throws FileChangedError for a slice of a file that changed length', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.bytes = fileOf(7 * MIB);
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
  });

  it('throws FileChangedError for a slice past the end of a file that shrank, and asks once', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    const before = server.ranges.length;
    server.bytes = fileOf(5 * MIB);
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
    expect(server.ranges.length - before).toBe(1);
    expect(isStale(file)).toBe(true);
  });

  it('throws FileChangedError for a slice of a file that is gone, and asks once', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    const before = server.ranges.length;
    server.failures.push(statusError(404));
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
    expect(server.ranges.length - before).toBe(1);
    expect(isStale(file)).toBe(true);
  });

  it('throws FileChangedError when the server answers a slice whole', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.honor = false;
    const before = server.ranges.length;
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
    expect(server.ranges.length - before).toBe(1);
  });

  it('never downloads the whole file a later slice is answered with', async () => {
    serve(6 * MIB);
    const file = await openRanged();
    const { api: real } = await vi.importActual<typeof import('@/api/client')>('@/api/client');
    mockGet.mockImplementation((url: string, config: RequestConfig) => real.get(url, config));
    const getReader = vi.fn();
    const arrayBuffer = vi.fn();
    const cancel = vi.fn(async () => {});
    const fetchMock = vi.fn(async () => ({
      ok: true, status: 200, statusText: 'OK', headers: new Headers(), body: { getReader, cancel }, arrayBuffer,
    }) as unknown as Response);
    vi.stubGlobal('fetch', fetchMock);
    try {
      await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
    } finally {
      vi.unstubAllGlobals();
    }
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(getReader).not.toHaveBeenCalled();
    expect(arrayBuffer).not.toHaveBeenCalled();
    expect(isStale(file)).toBe(true);
  });

  it('retries a slice lost in transit or to a server error, then reads it', async () => {
    vi.useFakeTimers();
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.failures.push(new ApiError('Network Error', 'ERR_NETWORK'), statusError(503));
    const read = readOne(file, 5 * MIB, 5 * MIB + 10);
    await vi.advanceTimersByTimeAsync(2500);
    same(await read, server.bytes.subarray(5 * MIB, 5 * MIB + 10));
  });

  it('gives up on a slice that keeps failing', async () => {
    vi.useFakeTimers();
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.failures.push(statusError(503), statusError(503), statusError(503));
    const read = readOne(file, 5 * MIB, 5 * MIB + 10);
    const outcome = expect(read).rejects.toMatchObject({ status: 503 });
    await vi.advanceTimersByTimeAsync(2500);
    await outcome;
    expect(server.failures).toHaveLength(0);
  });

  it('throws FileChangedError at once for a slice the route found changing as it read', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    const before = server.ranges.length;
    server.failures.push(await refusal(503, FILE_CHANGED));
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toBeInstanceOf(FileChangedError);
    expect(server.ranges.length - before).toBe(1);
    expect(isStale(file)).toBe(true);
  });

  it('reads the file whole when the opening slice finds it changing, without asking again', async () => {
    const server = serve(6 * MIB);
    server.failures.push(await refusal(503, FILE_CHANGED));
    same(await openWhole(), server.bytes);
    expect(server.ranges).toEqual(['bytes=0-4194303', undefined]);
  });

  it('still retries a 503 that is not the file changing', async () => {
    const unavailable = await refusal(503, { detail: 'Sandbox unavailable' });
    vi.useFakeTimers();
    const server = serve(6 * MIB);
    server.failures.push(unavailable);
    const opening = openRanged();
    await vi.advanceTimersByTimeAsync(500);
    const file = await opening;
    expect(file.length).toBe(6 * MIB);
    server.failures.push(unavailable);
    const read = readOne(file, 5 * MIB, 5 * MIB + 10);
    await vi.advanceTimersByTimeAsync(500);
    same(await read, server.bytes.subarray(5 * MIB, 5 * MIB + 10));
    expect(server.ranges.filter((r) => r === `bytes=${5 * MIB}-${5 * MIB + 9}`)).toHaveLength(2);
  });

  it('bounds later slices by silence alone, and the opening and whole downloads not at all', async () => {
    serve(14 * MIB, { cap: 8 * MIB });
    const file = await openRanged();
    await readOne(file, 5 * MIB, 5 * MIB + 65_536);
    await readOne(file, 4 * MIB, 14 * MIB);
    // The opening 4 MiB, a 64 KiB slice, then 10 MiB asked of an answer
    // capped at 8 MiB, and the 2 MiB left.
    const configs = mockGet.mock.calls.map(([, config]) => config as RequestConfig);
    expect(configs.map((config) => config.timeout)).toEqual([undefined, undefined, undefined, undefined]);
    expect(configs.map((config) => config.idleTimeout)).toEqual([undefined, 30_000, 30_000, 30_000]);
    // The opening takes a whole answer as one; only a later slice needs a part.
    expect(configs.map((config) => config.expectStatus)).toEqual([undefined, 206, 206, 206]);

    serve(6 * MIB, { exposeRange: false });
    mockGet.mockClear();
    await openWorkspaceFileRanged('ws-1', 'a.pdf');
    const whole = mockGet.mock.calls.map(([, config]) => config as RequestConfig);
    expect(whole.map((config) => [config.timeout, config.idleTimeout])).toEqual([[undefined, undefined], [undefined, undefined]]);
  });

  it('retries a slice whose answer went silent', async () => {
    const late = await wentSilent();
    expect(late.status).toBeUndefined();
    expect(late.name).not.toBe('CanceledError');
    vi.useFakeTimers();
    const server = serve(6 * MIB);
    const file = await openRanged();
    server.failures.push(late);
    const read = readOne(file, 5 * MIB, 5 * MIB + 10);
    await vi.advanceTimersByTimeAsync(500);
    same(await read, server.bytes.subarray(5 * MIB, 5 * MIB + 10));
  });

  it('does not retry a refusal', async () => {
    const server = serve(6 * MIB);
    const file = await openRanged();
    const before = server.ranges.length;
    server.failures.push(statusError(403));
    await expect(readOne(file, 5 * MIB, 5 * MIB + 10)).rejects.toMatchObject({ status: 403 });
    expect(server.ranges.length - before).toBe(1);
    expect(isStale(file)).toBe(false);
  });

  describe('several spans', () => {
    const SPANS: Span[] = [[5 * MIB, 5 * MIB + 16_384], [4 * MIB, 4 * MIB + 1], [6 * MIB - 100, 6 * MIB]];

    it('reads them in one request, in the order asked', async () => {
      const server = serve(6 * MIB);
      // What looks like a part's headers inside a slice is the slice's own bytes.
      server.bytes.set(Buffer.from('\r\n\r\n\r\n--b\r\nContent-Range: bytes 0-1/2\r\n\r\n'), 5 * MIB + 10);
      const file = await openRanged();
      const before = server.ranges.length;
      const slices = await file.read(SPANS);
      expect(slices).toHaveLength(3);
      slices.forEach((bytes, i) => same(bytes, server.bytes.subarray(...SPANS[i])));
      // The first is also the `Range`, for a server that does not know the rest.
      expect(server.ranges.slice(before)).toEqual([`bytes=${5 * MIB}-${5 * MIB + 16_383}`]);
      expect(server.slices).toEqual([SPANS.map(([begin, end]) => `${begin}-${end - 1}`).join(',')]);
    });

    it('gives each slice a buffer of its own, which pdf.js may hand to its worker', async () => {
      serve(6 * MIB);
      const slices = await (await openRanged()).read(SPANS);
      for (const bytes of slices) expect(bytes.buffer.byteLength).toBe(bytes.byteLength);
    });

    it('returns the first alone from a server that answers one slice a request', async () => {
      const server = serve(6 * MIB, { groups: false });
      const slices = await (await openRanged()).read(SPANS);
      expect(slices).toHaveLength(1);
      same(slices[0], server.bytes.subarray(...SPANS[0]));
    });

    it.each<[string, (server: Server) => void]>([
      ['another version', (server) => { server.etag = '"v2"'; }],
      ['another length', (server) => { server.bytes = fileOf(7 * MIB); }],
    ])('throws FileChangedError for an answer from %s', async (_name, change) => {
      const server = serve(6 * MIB);
      const file = await openRanged();
      change(server);
      await expect(file.read(SPANS)).rejects.toBeInstanceOf(FileChangedError);
      expect(isStale(file)).toBe(true);
    });

    it.each([null, 'W/"v1"'])('keeps nothing of an answer whose version was lost on the way (%s), and does not take it for a change', async (etag) => {
      const server = serve(6 * MIB);
      const file = await openRanged();
      server.etag = etag;
      await expect(file.read(SPANS)).rejects.toThrow('Several slices came without their version');
      expect(isStale(file)).toBe(false);
    });

    it.each([403, 404, 416, 503])('asks once, and takes a %i for no word on the file', async (status) => {
      const server = serve(6 * MIB);
      const file = await openRanged();
      const before = server.ranges.length;
      server.failures.push(statusError(status));
      await expect(file.read(SPANS)).rejects.toMatchObject({ status });
      expect(server.ranges.length - before).toBe(1);
      expect(isStale(file)).toBe(false);
      same(await readOne(file, ...SPANS[0]), server.bytes.subarray(...SPANS[0]));
    });

    it.each<[string, (body: Buffer) => Buffer]>([
      ['cut short', (body) => body.subarray(0, -20)],
      ['missing its end', (body) => body.subarray(0, -'\r\n--b--\r\n'.length)],
      ['a byte short in a part before the last', (body) => Buffer.concat([body.subarray(0, 1000), body.subarray(1001)])],
      ['a byte long in a part before the last', (body) => Buffer.concat([body.subarray(0, 1000), Buffer.from('x'), body.subarray(1000)])],
    ])('refuses an answer %s', async (_name, damage) => {
      serve(6 * MIB);
      const file = await openRanged();
      const answer = mockGet.getMockImplementation()!;
      mockGet.mockImplementation(async (...args: unknown[]) => {
        const res = await answer(...args);
        return { ...res, data: new Uint8Array(damage(Buffer.from(res.data))).buffer };
      });
      await expect(file.read(SPANS)).rejects.toThrow('A file slice arrived incomplete');
      expect(isStale(file)).toBe(false);
    });

    it('takes the whole file in answer for no word on the file, and leaves it unread', async () => {
      const server = serve(6 * MIB);
      const file = await openRanged();
      server.honor = false;
      await expect(file.read(SPANS)).rejects.toThrow('Several slices were not answered as slices');
      expect(isStale(file)).toBe(false);
    });
  });
});
