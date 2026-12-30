// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { sseEvent, sseReader } from '../sse';

const encode = (text: string) => new TextEncoder().encode(text);

const TEXT = 'id: 7\nevent: message_chunk\ndata: {"content":"héllo 中文 🙂"}\n\n';
const FRAME = { id: '7', event: 'message_chunk', data: '{"content":"héllo 中文 🙂"}' };
const NEXT = 'id: 8\nevent: run_end\ndata: {"a":{"b":1}}\n\n';
const AFTER = { id: '8', event: 'run_end', data: '{"a":{"b":1}}' };

describe('sseReader', () => {
  it('reads frames cut at any byte, inside a character included, each once', () => {
    const bytes = encode(TEXT + NEXT + ': ping\n\n' + TEXT);
    const all = (chunks: Uint8Array[], early: boolean) => {
      const sse = sseReader();
      return chunks.flatMap((chunk) => [...sse.read(chunk) ?? [], ...(early && sse.take()) || []]);
    };
    for (const early of [false, true]) {
      for (let at = 1; at < bytes.length; at++) {
        expect(all([bytes.slice(0, at), bytes.slice(at)], early)).toEqual([FRAME, AFTER, FRAME]);
      }
      expect(all(Array.from(bytes, (_, i) => bytes.slice(i, i + 1)), early)).toEqual([FRAME, AFTER, FRAME]);
    }
  });

  // The thread stream counts what this returns as heard, and a reconnect asks
  // for what it has not heard.
  it('tells a keepalive from part of a frame', () => {
    const { read } = sseReader();
    expect([': ping\n\n', ':keepalive\n\n', 'event: status\n', 'data: {"a"', ':1}\n', '\n'].map((text) => read(encode(text)))).toEqual([
      [], [], null, null, null, [{ id: undefined, event: 'status', data: '{"a":1}' }],
    ]);
  });

  it('gives the open frame once its data line is complete, and only once', () => {
    const bytes = encode(TEXT);
    for (let at = 1; at < bytes.length; at++) {
      const sse = sseReader();
      expect(sse.read(bytes.slice(0, at))).toBeNull();
      const taken = at === bytes.length - 1;
      expect(sse.take()).toEqual(taken ? [FRAME] : null);
      expect(sse.take()).toBeNull();
      expect(sse.read(bytes.slice(at))).toEqual(taken ? null : [FRAME]);
      expect(sse.take()).toBeNull();
    }
  });

  it('counts the last line as complete when the server closed the stream', () => {
    const left = (text: string) => {
      const sse = sseReader();
      sse.read(encode(text));
      sse.end();
      return sse.take();
    };
    expect(left(TEXT.trimEnd())).toEqual([FRAME]);
    expect(left(TEXT.trimEnd() + '\n')).toEqual([FRAME]);
    expect(left(TEXT)).toBeNull();
    expect(left('id: 7\nevent: run_end')).toBeNull();
    expect(left(': ping')).toBeNull();
  });

  it('ends a line at its newline when a proxy put a carriage return before it', () => {
    const crlf = encode(TEXT.replaceAll('\n', '\r\n'));
    for (let at = 1; at < crlf.length; at++) {
      const sse = sseReader();
      expect(sse.read(crlf.slice(0, at))).toBeNull();
      const taken = at >= crlf.length - 2;
      expect(sse.take()).toEqual(taken ? [FRAME] : null);
      expect(sse.read(crlf.slice(at))).toEqual(taken ? null : [FRAME]);
    }
    const ping = sseReader();
    expect([': ping\r', '\n\r\n'].map((text) => ping.read(encode(text)))).toEqual([null, []]);
  });
});

describe('sseEvent', () => {
  it('puts the event and a numeric id on the payload', () => {
    expect(sseEvent(FRAME)).toEqual({ content: 'héllo 中文 🙂', event: 'message_chunk', _eventId: 7 });
  });

  it('leaves both off a frame that names neither', () => {
    expect(sseEvent({ id: undefined, event: undefined, data: '{"a":1}' })).toEqual({ a: 1 });
  });
});
