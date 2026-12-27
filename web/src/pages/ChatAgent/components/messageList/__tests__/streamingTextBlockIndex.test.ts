/**
 * Which prose is still being written: the last text, unless the model turned
 * away from it to a step or to a call drawn as a card of its own.
 */
import { describe, it, expect } from 'vitest';
import { streamingTextBlockIndex } from '../contentProjection';
import type { RenderBlock } from '../buildRenderBlocks';

const text = { type: 'text', key: 'text-0', segment: { type: 'text', content: 'Sending it now', order: 0 } } as RenderBlock;
const card = (type: string) => ({ type, key: `${type}-1` }) as unknown as RenderBlock;

describe('streamingTextBlockIndex', () => {
  it('is the last text with nothing after it', () => {
    expect(streamingTextBlockIndex([text])).toBe(0);
  });

  it.each(['agent_message', 'delegate_to_analyst', 'create_workspace'])('ends the prose before a %s card', (type) => {
    expect(streamingTextBlockIndex([text, card(type)])).toBe(-1);
  });

  it('is the text written after the card', () => {
    expect(streamingTextBlockIndex([text, card('agent_message'), { ...text, key: 'text-2' } as RenderBlock])).toBe(2);
  });

  it('is the text written after a step still running', () => {
    const running = { type: 'activity', key: 'activity-0', items: [{ type: 'tool_call', _liveState: 'active' }] } as unknown as RenderBlock;
    expect(streamingTextBlockIndex([running, text])).toBe(1);
    expect(streamingTextBlockIndex([text, running])).toBe(-1);
  });
});
