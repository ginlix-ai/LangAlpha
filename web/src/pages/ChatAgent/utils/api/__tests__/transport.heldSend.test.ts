/**
 * A message held behind a move or a /compact is saved nowhere yet, and closing
 * the tab drops it, so the browser asks before the page goes.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { postSSEStream } from '../transport';

vi.mock('@/api/client', () => ({ api: { defaults: { baseURL: '' } } }));
vi.mock('@/lib/authToken', () => ({ getAuthHeaders: async () => ({}) }));

const frame = (event: string, data: Record<string, unknown>) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
const asksBeforeClosing = () => !window.dispatchEvent(new Event('beforeunload', { cancelable: true }));

/** Sends a message whose stream carries `frames`, then ends or breaks; what
 * closing the tab would do after each frame, and once the send is over. */
async function send(frames: string[], breaks = false): Promise<boolean[]> {
  const rest = frames.map((f) => new TextEncoder().encode(f));
  const read = async () => {
    const value = rest.shift();
    if (value) return { done: false, value };
    if (breaks) throw new TypeError('network error');
    return { done: true, value: undefined };
  };
  vi.stubGlobal('fetch', async () => ({ ok: true, status: 200, headers: { get: () => null }, body: { getReader: () => ({ read }) } }));
  const asked: boolean[] = [];
  await postSSEStream('/api/v1/threads/t/messages', {}, { onEvent: () => asked.push(asksBeforeClosing()) }).catch(() => {});
  return [...asked, asksBeforeClosing()];
}

describe('postSSEStream: a held message', () => {
  afterEach(() => vi.unstubAllGlobals());

  it.each(['move', 'compact'])('asks before the tab closes until the run has it (%s)', async (reason) => {
    expect(await send([
      frame('turn_held', { status: 'held', reason }),
      frame('turn_held', { status: 'released' }),
      frame('metadata', { run_id: 'r' }),
    ])).toEqual([true, true, false, false]);
  });

  it('never asks about one nothing held', async () => {
    expect(await send([frame('metadata', { run_id: 'r' })])).toEqual([false, false]);
  });

  it('stops asking when the send breaks off', async () => {
    expect(await send([frame('turn_held', { status: 'held', reason: 'move' })], true)).toEqual([true, false]);
  });
});
