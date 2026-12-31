import { pdfjs } from 'react-pdf';
import type { PDFDataRangeTransport } from 'pdfjs-dist';
import { FileChangedError, type RangedFile, type Span } from '@/lib/rangedFile';

/**
 * The reads sent at once: a browser holds a host to six connections over
 * HTTP/1.1 and queues the rest, where the panel's own requests would wait
 * behind every range pdf.js asked for. Queued here instead, the ranges a
 * closed document still had waiting are dropped before they are sent.
 */
const MAX_IN_FLIGHT = 6;
/**
 * The most one request asks for: the slices the server takes (`SLICES_MAX` in
 * `src/server/utils/file_slices.py`), and few enough bytes that no page waits
 * on one long answer.
 */
const MAX_SPANS = 64;
const MAX_BYTES = 4 * 1024 * 1024;

/** Bytes read as one span: what pdf.js asked for back to back, `asked` in its pieces. */
interface Run {
  span: Span;
  asked: Span[];
}

interface RangeListeners {
  /** A slice arrived. */
  onRead: (span: Span) => void;
  /** The spans were lost, and nothing more is read. */
  onFail: (error: unknown, spans: Span[]) => void;
}

const sizeOf = ([begin, end]: Span) => end - begin;

/**
 * How pdf.js reads a ranged file. Its transport has no way to fail a request,
 * so a slice that could not be read would leave the document waiting forever;
 * `onFail` hears of it instead.
 */
export function rangeTransport(file: RangedFile, { onRead, onFail }: RangeListeners): PDFDataRangeTransport {
  // pdf.js hands what it is given to its worker, which detaches it, and the
  // cached file keeps its own bytes for the next document.
  const transport = new pdfjs.PDFDataRangeTransport(file.length, file.initial.slice());
  // pdf.js aborts the transport when it destroys the document, and nothing
  // asked for before then is wanted after.
  const stop = new AbortController();
  const queue: Run[] = [];
  let inFlight = 0;
  let gathering = false;
  /** Until a server does not answer several spans together. */
  let grouped = true;

  const nextRuns = (): Run[] => {
    let count = 1;
    let bytes = sizeOf(queue[0].span);
    while (grouped && count < queue.length && count < MAX_SPANS) {
      bytes += sizeOf(queue[count].span);
      if (bytes > MAX_BYTES) break;
      count += 1;
    }
    return queue.splice(0, count);
  };

  const deliver = ({ span, asked }: Run, bytes: Uint8Array) => {
    onRead(span);
    for (const [begin, end] of asked) {
      // pdf.js drops a closing document's readers before it aborts the
      // transport, and a slice handed to a reader that is gone throws.
      try {
        // Each piece in a buffer of its own, since the worker detaches it.
        transport.onDataRange(begin, asked.length === 1 ? bytes : bytes.slice(begin - span[0], end - span[0]));
      } catch {
        /* the document it was for is closing */
      }
    }
  };

  const pump = () => {
    while (inFlight < MAX_IN_FLIGHT && queue.length > 0 && !stop.signal.aborted) {
      const runs = nextRuns();
      const spans = runs.map((run) => run.span);
      inFlight += 1;
      file.read(spans, stop.signal).then(
        (slices) => {
          inFlight -= 1;
          if (stop.signal.aborted) return;
          if (slices.length < runs.length) {
            grouped = false;
            queue.unshift(...runs.slice(slices.length));
          }
          pump();
          slices.forEach((bytes, i) => deliver(runs[i], bytes));
        },
        (error: unknown) => {
          inFlight -= 1;
          if (stop.signal.aborted) return;
          // Something on the way may refuse several spans and serve each alone,
          // so only a span asked for alone is lost. A file that changed is gone
          // however it is asked for.
          if (runs.length > 1 && !(error instanceof FileChangedError)) {
            grouped = false;
            queue.unshift(...runs);
            pump();
            return;
          }
          // The document waits on these for good, so the rest is of no use.
          transport.abort();
          onFail(error, spans);
        },
      );
    }
  };

  // pdf.js asks for the ranges it wants together one message at a time, so
  // they are sent once the messages already here are in: opening a flat page
  // tree wants a small one around every page, the last page's first. Where the
  // pages are small those lie back to back, and the server would read each on
  // its own.
  transport.requestDataRange = (begin: number, end: number) => {
    const last = queue.at(-1);
    const joins = last && (last.span[1] === begin || last.span[0] === end)
      && sizeOf(last.span) + end - begin <= MAX_BYTES;
    if (joins) {
      last.span = [Math.min(last.span[0], begin), Math.max(last.span[1], end)];
      last.asked.push([begin, end]);
    } else {
      queue.push({ span: [begin, end], asked: [[begin, end]] });
    }
    if (gathering) return;
    gathering = true;
    setTimeout(() => {
      gathering = false;
      pump();
    }, 0);
  };
  transport.abort = () => {
    stop.abort();
    queue.length = 0;
  };
  return transport;
}
