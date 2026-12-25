// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { MessageRecord } from '../../../hooks/utils/types';
import { handleTextContent } from '../mainEventHandlers';
import { shownStop, withCallEnd } from '../stopBubble';
import type { StreamRefs } from '../../streamRefs';

const reply = (stopped?: unknown): MessageRecord => ({ id: 'a1', role: 'assistant', ...(stopped ? { stopped } : {}) });

describe('withCallEnd', () => {
  it('marks a reply cut off or declined', () => {
    expect(withCallEnd(reply(), 'length').stopped).toBe('length');
    expect(withCallEnd(reply(), 'refusal').stopped).toBe('refusal');
  });

  it('clears the mark once a later call finishes', () => {
    expect(withCallEnd(reply('length'), 'stop').stopped).toBeUndefined();
    expect(withCallEnd(reply('length'), undefined).stopped).toBeUndefined();
  });

  it('leaves a stop of the turn itself', () => {
    expect(withCallEnd(reply(true), 'length').stopped).toBe(true);
    expect(withCallEnd(reply('suspension'), 'stop').stopped).toBe('suspension');
  });

  it('returns the same message when nothing changed', () => {
    const msg = reply();
    expect(withCallEnd(msg, 'stop')).toBe(msg);
  });
});

describe('a finish on the last piece of text', () => {
  it('marks the reply and keeps the text', () => {
    let messages = [reply()];
    handleTextContent({
      assistantMessageId: 'a1', content: 'Half an ans', finishReason: 'length',
      refs: { contentOrderCounterRef: { current: 0 } } as unknown as StreamRefs,
      setMessages: (next) => { messages = typeof next === 'function' ? next(messages) : next; },
    });
    expect(messages[0]).toMatchObject({ content: 'Half an ans', stopped: 'length' });
  });
});

describe('a finish that arrives after a drop', () => {
  // The reconnect's bubble is empty, and goes when its stream ends.
  const finish = (earlier: MessageRecord, finishReason: string) => {
    let messages: MessageRecord[] = [earlier, { id: 'a2', role: 'assistant', continues: 'a1', isStreaming: true }];
    handleTextContent({
      assistantMessageId: 'a2', content: '', finishReason,
      refs: { contentOrderCounterRef: { current: 0 } } as unknown as StreamRefs,
      setMessages: (next) => { messages = typeof next === 'function' ? next(messages) : next; },
    });
    return messages;
  };

  it('clears the cut-off mark on the bubble that holds the answer', () => {
    const [earlier, reconnect] = finish({ ...reply('length'), content: 'The answer' }, 'stop');
    expect(earlier.stopped).toBeUndefined();
    expect(reconnect.isStreaming).toBe(false);
  });

  it('marks the bubble that holds the answer when that is what was cut off', () => {
    const [earlier, reconnect] = finish({ ...reply(), content: 'Half an ans' }, 'length');
    expect(earlier.stopped).toBe('length');
    expect(reconnect.stopped).toBeUndefined();
  });

  it('leaves a stop of the turn itself', () => {
    expect(finish({ ...reply(true), content: 'Half' }, 'stop')[0].stopped).toBe(true);
  });
});

describe('shownStop', () => {
  it('shows a cut-off reply only as the settled turn’s last word', () => {
    expect(shownStop(reply('length'), true)).toBe('length');
    expect(shownStop(reply('length'), true, true)).toBeUndefined();
    expect(shownStop(reply('length'), false)).toBeUndefined();
  });

  it('leaves a failed turn to its own card', () => {
    expect(shownStop({ ...reply('refusal'), error: true }, true)).toBeUndefined();
  });

  it('shows a stop of the turn itself wherever it is', () => {
    expect(shownStop(reply(true), false, true)).toBe(true);
  });
});
