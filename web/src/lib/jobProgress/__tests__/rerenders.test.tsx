/**
 * A tick re-renders only the readers of the job that moved: the feed can send
 * a job's records a few times a second, and every other row holds still. A
 * read that brings nothing new, and a record sent again unchanged, re-render
 * no one.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { act, render } from '@testing-library/react';
import { applyLiveProgress, resetJobProgress, syncThreadProgress, useJobProgress, useToolCallProgress } from '../store';

afterEach(() => resetJobProgress());

const at = 1_900_000_000;
const THREAD = 't1';

describe('the store hooks', () => {
  it('re-render a reader only when its own job changes', () => {
    applyLiveProgress({ commandId: 'bg-a', toolCallId: 'call_a', threadId: THREAD, agent: 'main' }, [{ kind: 'progress', id: '', done: 0 }], at);
    applyLiveProgress({ commandId: 'bg-b', toolCallId: 'call_b', threadId: THREAD, agent: 'main' }, [{ kind: 'progress', id: '', done: 0 }], at);
    const renders = { a: 0, b: 0, call: 0 };
    function ByCommand({ id, name }: { id: string; name: 'a' | 'b' }) {
      useJobProgress(id);
      renders[name] += 1;
      return null;
    }
    function ByCall() {
      useToolCallProgress({ threadId: THREAD, agent: 'main', toolCallId: 'call_b' });
      renders.call += 1;
      return null;
    }
    render(<><ByCommand id="bg-a" name="a" /><ByCommand id="bg-b" name="b" /><ByCall /></>);
    for (let done = 1; done <= 4; done += 1) {
      act(() => applyLiveProgress({ commandId: 'bg-a' }, [{ kind: 'progress', id: '', done }], at + done));
    }
    expect(renders).toEqual({ a: 5, b: 1, call: 1 });
  });

  it('re-render no one for a read with nothing new, or a record sent again unchanged', () => {
    const record = { kind: 'progress', id: '', done: 3 };
    applyLiveProgress({ commandId: 'bg-a', toolCallId: 'call_a', threadId: THREAD, agent: 'main' }, [record], at);
    let renders = 0;
    function Reader() {
      useToolCallProgress({ threadId: THREAD, agent: 'main', toolCallId: 'call_a' });
      renders += 1;
      return null;
    }
    render(<Reader />);
    act(() => syncThreadProgress(THREAD, [{ commandId: 'bg-a', toolCallId: 'call_a', records: [{ record, at, ageMs: 2000 }] }], Date.now()));
    act(() => applyLiveProgress({ commandId: 'bg-a' }, [record], at + 20));
    expect(renders).toBe(1);
  });
});
