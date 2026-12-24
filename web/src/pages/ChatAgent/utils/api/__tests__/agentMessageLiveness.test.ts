import { beforeEach, describe, expect, it, vi } from 'vitest';

const mockGet = vi.hoisted(() => vi.fn());
vi.mock('@/api/client', () => ({ api: { get: mockGet, defaults: { baseURL: '' } } }));

import { getAgentMessageLiveness } from '../messages';

const row = (id: string) => ({ message_id: id, thread_id: 't', as_report: false, turn_index: 1 });

describe('getAgentMessageLiveness', () => {
  beforeEach(() => mockGet.mockReset());

  it('asks once for the sends a transcript draws together, and answers each its own', async () => {
    mockGet.mockResolvedValue({ data: { messages: [row('a'), row('c')] } });
    const [a, b, c, again] = await Promise.all(['a', 'b', 'c', 'a'].map((id) => getAgentMessageLiveness(id)));
    expect(mockGet).toHaveBeenCalledTimes(1);
    expect(mockGet.mock.calls[0][1]).toEqual({ params: { messages: 'a,b,c' }, timeout: 5000 });
    expect([a?.message_id, b, c?.message_id, again?.message_id]).toEqual(['a', null, 'c', 'a']);
  });

  it('splits more sends than one call takes, and fails only the asks of a call that failed', async () => {
    mockGet.mockImplementation((_url?: string, config?: { params: { messages: string } }) => {
      if (!config) return Promise.resolve({ data: {} });
      return config.params.messages.startsWith('m0,')
        ? Promise.reject(new Error('down'))
        : Promise.resolve({ data: { messages: [row('m100')] } });
    });
    const ids = Array.from({ length: 101 }, (_, i) => `m${i}`);
    const results = await Promise.allSettled(ids.map((id) => getAgentMessageLiveness(id)));
    const asks = mockGet.mock.calls.filter(([url]) => url === '/api/v1/threads/dispatches/liveness');
    expect(asks).toHaveLength(2);
    expect(results.slice(0, 100).every((r) => r.status === 'rejected')).toBe(true);
    expect(results[100]).toEqual({ status: 'fulfilled', value: row('m100') });
  });
});
