// @vitest-environment node
/**
 * Which row a turn's placement lands on: the user row that opened the turn,
 * past its steers. A null, which every Home turn on Home's own computer sends,
 * clears only the reply's own row, so a run with no row of its own (a resume)
 * never takes the badge off the turn above it.
 */
import { describe, expect, it } from 'vitest';
import type { HomeFallback } from '@/types/sse';
import type { MessageRecord } from '../../../hooks/utils/types';
import { stampHomeFallback } from '../turnPlacement';

const CLOUD: HomeFallback = {
  computer_id: 'mac-1', computer_name: 'MacBook Pro',
  cloud_computer_id: 'cloud-1', cloud_name: 'Cloud One',
  at: '2026-12-07T18:00:00Z', reason: 'unreachable',
};

const user = (id: string, extra: Record<string, unknown> = {}) => ({ id, role: 'user', content: id, ...extra }) as MessageRecord;
const reply = (id: string, extra: Record<string, unknown> = {}) => ({ id, role: 'assistant', content: '', ...extra }) as MessageRecord;

describe('stampHomeFallback', () => {
  it('puts the stand-in on the row that opened the turn, past a steer', () => {
    const rows = [user('u1'), reply('a1'), user('s1', { steeringDelivered: true }), reply('a1b', { isSteering: true })];
    const out = stampHomeFallback(rows, 'a1b', CLOUD);
    expect(out[0].homeFallback).toEqual(CLOUD);
    expect(out[2].homeFallback).toBeUndefined();
  });

  it("clears a retry's own row when it runs back on Home", () => {
    const rows = [user('u1', { homeFallback: CLOUD }), reply('a1')];
    expect(stampHomeFallback(rows, 'a1', null)[0].homeFallback).toBeUndefined();
  });

  it('clears its row on a retry that keeps an earlier bubble of the turn, as after a reconnect', () => {
    const rows = [
      user('u1', { homeFallback: CLOUD, turnIndex: 0 }),
      reply('a1', { turnIndex: 0 }),
      reply('a1-retry', { turnIndex: 0 }),
    ];
    expect(stampHomeFallback(rows, 'a1-retry', null)[0].homeFallback).toBeUndefined();
  });

  it('leaves the turn above alone for a resume on Home, which has no row of its own', () => {
    const rows = [user('u1', { homeFallback: CLOUD }), reply('a1'), reply('assistant-hitl-1')];
    expect(stampHomeFallback(rows, 'assistant-hitl-1', null)).toBe(rows);
  });

  it('changes nothing for a turn at home whose row has no stand-in', () => {
    const rows = [user('u1'), reply('a1')];
    expect(stampHomeFallback(rows, 'a1', null)).toBe(rows);
  });
});
