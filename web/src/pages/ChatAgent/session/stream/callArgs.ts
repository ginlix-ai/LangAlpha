/**
 * The top-level string arguments of a call read off its arguments while the
 * model is still writing them: a ShowWidget call's `html` and `title`, so the
 * transcript draws the widget as it is written, and a send_message call's
 * `text` and `target`, so a bot's conversation draws its message. The
 * arguments arrive as raw deltas of one JSON object; this keeps just enough
 * of a JSON scanner to know when it is inside one of those top-level strings
 * and decodes it as it arrives.
 *
 * Each feed costs the delta, not the arguments so far: the scanner's position
 * is carried in the returned state, which is a new object every time (the
 * stream updaters it runs in may be replayed, so nothing is changed in place).
 */

import type { CallArgsScan, StreamedArg } from '@/types/chat';

export type { CallArgsScan };

export const EMPTY_CALL_ARGS: CallArgsScan = {
  depth: 0,
  string: null,
  escape: null,
  highSurrogate: '',
  key: '',
  expectValue: false,
  values: {},
};

/** The top-level string arguments the scanner keeps. */
const KEPT: ReadonlySet<string> = new Set<StreamedArg>(['html', 'title', 'text', 'target']);
const isKept = (key: string): key is StreamedArg => KEPT.has(key);

const SIMPLE_ESCAPES: Record<string, string> = {
  '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t',
};
const HEX4 = /^[0-9a-fA-F]{4}$/;

const isHigh = (unit: number) => unit >= 0xd800 && unit <= 0xdbff;
const isLow = (unit: number) => unit >= 0xdc00 && unit <= 0xdfff;

/** `state` with `delta`, the next piece of the arguments' JSON text, read. */
export function feedCallArgs(state: CallArgsScan, delta: string): CallArgsScan {
  if (!delta) return state;
  let { depth, string, escape, highSurrogate, key, expectValue, values } = state;

  // Decoded text for the string being read, joined once per feed.
  let out = '';
  const emit = (decoded: string) => {
    if (!decoded) return;
    if (highSurrogate) {
      // A lone high half stays as it was written; a pair joins as one character.
      out += highSurrogate;
      highSurrogate = '';
    }
    out += decoded;
  };
  const emitUnit = (unit: number) => {
    if (isHigh(unit)) {
      if (highSurrogate) out += highSurrogate;
      highSurrogate = String.fromCharCode(unit);
    } else if (isLow(unit) && highSurrogate) {
      out += highSurrogate + String.fromCharCode(unit);
      highSurrogate = '';
    } else {
      emit(String.fromCharCode(unit));
    }
  };
  const flush = () => {
    if (!out) return;
    // While a value is read, `key` names its argument.
    if (string === 'value' && isKept(key)) values = { ...values, [key]: (values[key] ?? '') + out };
    else if (string === 'key') key += out;
    out = '';
  };

  let i = 0;
  const n = delta.length;
  while (i < n) {
    if (string !== null) {
      if (escape !== null) {
        escape += delta[i++];
        if (escape[0] === 'u') {
          if (escape.length < 5) continue;
          const hex = escape.slice(1);
          if (HEX4.test(hex)) emitUnit(parseInt(hex, 16));
          else emit(escape);
        } else {
          emit(SIMPLE_ESCAPES[escape] ?? escape);
        }
        escape = null;
        continue;
      }
      // A run of plain characters up to the next backslash or quote.
      let stop = i;
      while (stop < n && delta[stop] !== '\\' && delta[stop] !== '"') stop++;
      if (stop > i) {
        if (string !== 'skip') {
          const run = delta.slice(i, stop);
          if (highSurrogate && isLow(run.charCodeAt(0))) {
            out += highSurrogate + run;
            highSurrogate = '';
          } else {
            emit(run);
          }
        }
        i = stop;
        continue;
      }
      if (delta[i] === '\\') {
        escape = '';
        i++;
        continue;
      }
      // The closing quote.
      i++;
      if (highSurrogate) {
        out += highSurrogate;
        highSurrogate = '';
      }
      flush();
      string = null;
      continue;
    }

    const c = delta[i++];
    if (c === '"') {
      if (depth === 1 && !expectValue) {
        string = 'key';
        key = '';
      } else if (depth === 1 && expectValue) {
        expectValue = false;
        if (isKept(key)) {
          string = 'value';
          values = { ...values, [key]: '' };
        } else {
          string = 'skip';
        }
      } else {
        string = 'skip';
      }
    } else if (c === '{' || c === '[') {
      depth++;
      if (depth === 2) expectValue = false;
    } else if (c === '}' || c === ']') {
      depth = Math.max(0, depth - 1);
    } else if (depth === 1 && c === ':') {
      expectValue = true;
    } else if (depth === 1 && c === ',') {
      expectValue = false;
    }
  }
  flush();
  return { depth, string, escape, highSurrogate, key, expectValue, values };
}
