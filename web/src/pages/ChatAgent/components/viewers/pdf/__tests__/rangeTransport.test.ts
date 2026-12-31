// @vitest-environment node
/**
 * The transport pdf.js reads a ranged file through: what it asks for together
 * sent as one read, at most six out at once, in the order pdf.js asked, nothing
 * sent or delivered once the document is gone, and pdf.js given a first slice
 * of its own.
 */
import { describe, it, expect, vi } from 'vitest';
import { FileChangedError, type RangedFile, type Span } from '@/lib/rangedFile';
import { rangeTransport } from '../rangeTransport';

vi.mock('react-pdf', () => ({
  pdfjs: {
    PDFDataRangeTransport: class {
      delivered: [number, Uint8Array][] = [];
      /** What a closing document leaves before pdf.js aborts the transport. */
      readersGone = false;
      constructor(public length: number, public initialData: Uint8Array) {}
      onDataRange(begin: number, chunk: Uint8Array) {
        if (this.readersGone) throw new Error('#onReceiveData - no `PDFDataTransportStreamRangeReader` instance found.');
        this.delivered.push([begin, chunk]);
      }
    },
  },
}));

const MIB = 1024 * 1024;

interface FakeTransport {
  initialData: Uint8Array;
  delivered: [number, Uint8Array][];
  readersGone: boolean;
  requestDataRange: (begin: number, end: number) => void;
  abort: () => void;
}

interface Read {
  spans: Span[];
  signal?: AbortSignal;
  settled: boolean;
  /** Answers the first `count` spans, each filled with the read's place among them. */
  answer: (count?: number) => void;
  reject: (error: unknown) => void;
}

/** A file whose reads stay out until the test settles them. */
function setup(initial = new Uint8Array([1, 2, 3])) {
  const reads: Read[] = [];
  const file: RangedFile = {
    length: 100 * MIB,
    etag: '"v1"',
    initial,
    read: (spans, signal) => new Promise((resolve, reject) => {
      const read: Read = {
        spans,
        signal,
        settled: false,
        answer: (count = spans.length) => {
          read.settled = true;
          resolve(spans.slice(0, count).map(([begin, end]) => Uint8Array.from({ length: end - begin }, (_, i) => (begin + i) / 20)));
        },
        reject: (error) => { read.settled = true; reject(error); },
      };
      reads.push(read);
    }),
  };
  const onRead = vi.fn();
  const onFail = vi.fn();
  const transport = rangeTransport(file, { onRead, onFail }) as unknown as FakeTransport;
  const outstanding = () => reads.filter((r) => !r.settled).length;
  return { reads, transport, onRead, onFail, outstanding };
}

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

describe('rangeTransport', () => {
  const span = (i: number): Span => [i * 20, i * 20 + 10];
  /** Asks for `count` ten-byte spans, ten bytes apart, from the `from`th. */
  const ask = (transport: FakeTransport, count: number, from = 0) => {
    for (let i = from; i < from + count; i++) transport.requestDataRange(...span(i));
  };
  /** Six reads out, one span each, so what is asked for next has to wait. */
  const fill = async (transport: FakeTransport) => {
    for (let i = 0; i < 6; i++) {
      ask(transport, 1, i);
      await flush();
    }
  };

  it('sends what pdf.js asks for together as one read, and hands each slice over where it begins', async () => {
    const { reads, transport, onRead } = setup();
    ask(transport, 3, 4);
    expect(reads).toEqual([]);
    await flush();
    expect(reads.map((r) => r.spans)).toEqual([[span(4), span(5), span(6)]]);

    reads[0].answer();
    await flush();
    expect(transport.delivered).toEqual([4, 5, 6].map((i) => [i * 20, new Uint8Array(10).fill(i)]));
    expect(onRead.mock.calls).toEqual([[span(4)], [span(5)], [span(6)]]);
  });

  it('keeps one read to 64 spans and 4 MiB, unless one span is larger', async () => {
    const { reads, transport } = setup();
    ask(transport, 66);
    await flush();
    expect(reads.map((r) => r.spans.length)).toEqual([64, 2]);

    for (const [begin, end] of [[0, 3], [4, 5], [6, 7], [8, 17], [18, 19]]) transport.requestDataRange(begin * MIB, end * MIB);
    await flush();
    expect(reads.slice(2).map((r) => r.spans.map(([begin, end]) => (end - begin) / MIB))).toEqual([[3, 1], [1], [9], [1]]);
  });

  it('reads what is asked for back to back as one span, and hands over each piece in a buffer of its own', async () => {
    const { reads, transport, onRead, onFail } = setup();
    // pdf.js walks a page tree from its last page.
    for (const [begin, end] of [[60, 80], [20, 40], [0, 20], [40, 45]]) transport.requestDataRange(begin, end);
    await flush();
    expect(reads.map((r) => r.spans)).toEqual([[[60, 80], [0, 45]]]);

    // One read alone after a refusal is still the whole run.
    reads[0].reject(new Error('Request failed with status code 403'));
    await flush();
    expect(reads.slice(1).map((r) => r.spans)).toEqual([[[60, 80]], [[0, 45]]]);
    reads[1].answer();
    reads[2].answer();
    await flush();
    expect(transport.delivered).toEqual([
      [60, new Uint8Array(20).fill(3)], [20, new Uint8Array(20).fill(1)], [0, new Uint8Array(20).fill(0)], [40, new Uint8Array(5).fill(2)],
    ]);
    for (const [, bytes] of transport.delivered) expect(bytes.buffer.byteLength).toBe(bytes.byteLength);
    expect(onRead.mock.calls).toEqual([[[60, 80]], [[0, 45]]]);
    expect(onFail).not.toHaveBeenCalled();
  });

  it('ends a run at 4 MiB', async () => {
    const { reads, transport } = setup();
    for (let i = 0; i < 5; i++) transport.requestDataRange(i * MIB, (i + 1) * MIB);
    await flush();
    expect(reads.map((r) => r.spans)).toEqual([[[0, 4 * MIB]], [[4 * MIB, 5 * MIB]]]);
  });

  it('has at most six reads out, and gathers what waits for the next', async () => {
    const { reads, transport, outstanding } = setup();
    await fill(transport);
    ask(transport, 4, 6);
    await flush();
    expect(outstanding()).toBe(6);

    reads[0].answer();
    await flush();
    expect(reads.map((r) => r.spans).slice(6)).toEqual([[span(6), span(7), span(8), span(9)]]);
  });

  it('asks one span at a time for what a read of several was refused', async () => {
    const { reads, transport, onFail } = setup();
    ask(transport, 2);
    await flush();
    reads[0].reject(new Error('Request failed with status code 403'));
    await flush();
    expect(reads.slice(1).map((r) => r.spans)).toEqual([[span(0)], [span(1)]]);
    expect(onFail).not.toHaveBeenCalled();

    const failure = new Error('lost');
    reads[1].answer();
    reads[2].reject(failure);
    await flush();
    expect(onFail.mock.calls).toEqual([[failure, [span(1)]]]);
  });

  it('asks for nothing more of a file that changed, and says what was lost once', async () => {
    const { reads, transport, onFail } = setup();
    ask(transport, 7 * 64);
    await flush();
    expect(reads).toHaveLength(6);
    const failure = new FileChangedError();
    reads[1].reject(failure);
    reads[2].reject(new Error('Network Error'));
    reads[3].answer();
    await flush();
    expect(reads).toHaveLength(6);
    expect(reads[0].signal?.aborted).toBe(true);
    expect(onFail.mock.calls).toEqual([[failure, reads[1].spans]]);
    expect(transport.delivered).toEqual([]);
  });

  it('goes on a span at a time, in order, once a read of several answers the first alone', async () => {
    const { reads, transport, outstanding } = setup();
    ask(transport, 9);
    await flush();
    reads[0].answer(1);
    await flush();
    expect(reads.slice(1).map((r) => r.spans)).toEqual([1, 2, 3, 4, 5, 6].map((i) => [span(i)]));

    while (outstanding() > 0) {
      reads.find((r) => !r.settled)!.answer();
      await flush();
    }
    expect(transport.delivered.map(([begin]) => begin)).toEqual([0, 20, 40, 60, 80, 100, 120, 140, 160]);
  });

  it('drops what was queued and what arrives after an abort', async () => {
    const { reads, transport, onRead, onFail } = setup();
    await fill(transport);
    ask(transport, 2, 6);
    transport.abort();
    expect(reads.every((r) => r.signal?.aborted)).toBe(true);

    reads[0].answer();
    reads[1].reject(new Error('canceled'));
    for (const read of reads.slice(2)) read.answer();
    await flush();
    expect(reads).toHaveLength(6);
    expect(transport.delivered).toEqual([]);
    expect(onRead).not.toHaveBeenCalled();
    expect(onFail).not.toHaveBeenCalled();
  });

  it('lets a slice go quietly when its reader closed before the abort', async () => {
    const { reads, transport, onFail } = setup();
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      ask(transport, 1);
      await flush();
      // pdf.js cancels a closing document's readers first, and aborts the
      // transport only once its worker confirms the close.
      transport.readersGone = true;
      reads[0].answer();
      await flush();
      await flush();
    } finally {
      process.off('unhandledRejection', unhandled);
    }
    expect(unhandled).not.toHaveBeenCalled();
    expect(onFail).not.toHaveBeenCalled();
    expect(transport.delivered).toEqual([]);
  });

  it('gives pdf.js its own copy of the first slice', () => {
    const initial = new Uint8Array([1, 2, 3]);
    const { transport } = setup(initial);
    expect(transport.initialData).toEqual(initial);
    // pdf.js transfers what it is given to its worker, which detaches it; the
    // file keeps its bytes for the next document.
    structuredClone(transport.initialData, { transfer: [transport.initialData.buffer] });
    expect(transport.initialData.byteLength).toBe(0);
    expect(Array.from(initial)).toEqual([1, 2, 3]);
  });
});
