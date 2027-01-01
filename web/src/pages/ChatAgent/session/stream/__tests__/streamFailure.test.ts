/**
 * A Claude Code refusal on the stream, live or on a reload, reads in the
 * app's words where the app words it, with the link that fixes it; any
 * other keeps the server's.
 */
import { describe, it, expect, vi } from 'vitest';
import { buildRateLimitError } from '@/utils/rateLimitError';
import { readStreamFailure } from '../streamFailure';

// The self-hosted wording: a build with no plan page, whatever the run's host mode.
vi.mock('@/config/supportLinks', async (original) => ({ ...(await original<typeof import('@/config/supportLinks')>()), PLAN_URL: null }));

const t = (key: string, opts?: Record<string, unknown>) => (opts ? `${key}:${JSON.stringify(opts)}` : key);
const SERVER = 'Server words.';
const refusal = (fields: Record<string, unknown>) => ({ event: 'error', error: SERVER, type: 'claude_code_off', ...fields });

describe('readStreamFailure: a Claude Code refusal', () => {
  it.each(['needs_bigger_computer'])('words %s in the app', (reason) => {
    expect(readStreamFailure(refusal({ reason }), SERVER, null, 'ws-1', t)).toEqual({ message: `chat.claudeCode.off.${reason}` });
  });

  it('names the cap on turns', () => {
    expect(readStreamFailure(refusal({ reason: 'too_many_turns', limit: 2 }), SERVER, null, 'ws-1', t))
      .toEqual({ message: 'chat.claudeCode.off.too_many_turns:{"n":2}' });
  });

  it('words a refused setup token in the app, with the link to a new one', () => {
    const failure = readStreamFailure(refusal({ reason: 'token_refused' }), SERVER, null, 'ws-1', t);
    expect(failure?.message).toBe('chat.claudeCode.off.token_refused');
    expect(failure?.links).toHaveLength(1);
  });

  it("keeps the server's words for a reason the app does not word", () => {
    expect(readStreamFailure(refusal({ reason: 'server' }), SERVER, null, 'ws-1', t)).toBeUndefined();
  });

  it("carries a plan limit's window and reset for the card to word, with nothing to fix", () => {
    const until = '2026-11-06T20:40:00Z';
    expect(readStreamFailure(refusal({ reason: 'plan_stopped', window: 'five_hour', until, credits_billed: true }), SERVER, null, 'ws-1', t))
      .toEqual({ message: SERVER, planRefusal: { reason: 'plan_stopped', window: 'five_hour', until, creditsBilled: true } });
    expect(readStreamFailure(refusal({ reason: 'plan_limited', window: 'seven_day', until }), SERVER, null, 'ws-1', t))
      .toEqual({ message: SERVER, planRefusal: { reason: 'plan_limited', window: 'seven_day', until, creditsBilled: false } });
  });

  it("keeps the server's words for a plan limit without a time to word", () => {
    expect(readStreamFailure(refusal({ reason: 'plan_limited', window: 'five_hour' }), SERVER, null, 'ws-1', t)).toBeUndefined();
  });
});

describe('readStreamFailure: who pays for an upstream failure', () => {
  const upstream = (fields: Record<string, unknown>) => ({ event: 'error', error: SERVER, error_kind: 'upstream', ...fields });

  it('reads the payer and the account the server named', () => {
    const failure = readStreamFailure(upstream({ payer: 'own_key', account: 'DeepSeek' }), SERVER, null, 'ws-1', t);
    expect(failure?.payer).toBe('own_key');
    expect(failure?.account).toBe('DeepSeek');
  });

  it('drops a payer it does not know, so the card reads as it always did', () => {
    expect(readStreamFailure(upstream({ payer: 'someone' }), SERVER, null, 'ws-1', t)?.payer).toBeUndefined();
  });
});

describe("readStreamFailure: what the provider said and a subscription's limit", () => {
  const upstream = (fields: Record<string, unknown>) => ({ event: 'error', error: SERVER, error_kind: 'upstream', ...fields });
  const read = (fields: Record<string, unknown>) => readStreamFailure(upstream(fields), SERVER, null, 'ws-1', t);
  const until = '2026-11-06T20:40:00Z';

  it('passes the reason as sent, a new one included, for the report to name', () => {
    expect(read({ reason: 'out_of_credit' })?.reason).toBe('out_of_credit');
    expect(read({ reason: 'cosmic_rays' })?.reason).toBe('cosmic_rays');
    expect(read({ reason: '' })?.reason).toBeUndefined();
  });

  it('reads a plan limit with its window and reset', () => {
    expect(read({ reason: 'plan_limit', plan_limit: { plan: 'ChatGPT Plus', window: 'five_hour', until } })?.planLimit)
      .toEqual({ plan: 'ChatGPT Plus', window: 'five_hour', until });
  });

  it('keeps the plan when the window is one it cannot word', () => {
    expect(read({ plan_limit: { plan: 'Grok', window: 'fortnight', until } })?.planLimit)
      .toEqual({ plan: 'Grok', window: null, until });
  });

  it('keeps the plan when the reset is not a time', () => {
    expect(read({ plan_limit: { plan: 'Claude', window: 'seven_day', until: 'soon' } })?.planLimit)
      .toEqual({ plan: 'Claude', window: 'seven_day', until: null });
  });

  it('drops a plan limit that names no plan', () => {
    expect(read({ plan_limit: { window: 'five_hour', until } })?.planLimit).toBeUndefined();
    expect(read({ plan_limit: { plan: '  ', window: 'five_hour', until } })?.planLimit).toBeUndefined();
  });

  it('reads neither on a failure of our own', () => {
    const failure = readStreamFailure(
      { event: 'error', error: SERVER, error_kind: 'internal', reason: 'overloaded', plan_limit: { plan: 'Claude', window: null, until: null } },
      SERVER, null, 'ws-1', t,
    );
    expect(failure?.reason).toBeUndefined();
    expect(failure?.planLimit).toBeUndefined();
  });
});

describe('readStreamFailure: a machine that could not be set up', () => {
  it('keeps the server\'s reason and which machine, live or replayed', () => {
    const frame = {
      event: 'error', error: 'Python is damaged.', error_kind: 'computer_not_ready', error_code: 'install_failed',
      computer_id: 'comp-mac', computer_name: 'mini', response_id: 'run-3',
    };
    expect(readStreamFailure(frame, 'Python is damaged.', null, 'ws-1', t)).toEqual({
      message: 'Python is damaged.', kind: 'computer_not_ready',
      computer: { code: 'install_failed', id: 'comp-mac', name: 'mini' }, runId: 'run-3',
    });
  });
});

describe('readStreamFailure: a machine that did not answer', () => {
  it('carries the connect code for the card to word, live or replayed', () => {
    const frame = { event: 'error', error: 'mini is not connected.', error_kind: 'computer_unreachable', error_code: 'not_connected', response_id: 'run-1' };
    expect(readStreamFailure(frame, 'mini is not connected.', null, 'ws-1', t)).toEqual({
      message: 'mini is not connected.', kind: 'computer_unreachable', computer: { code: 'not_connected' }, runId: 'run-1',
    });
  });

  it('carries which computer did not answer, when the frame names one', () => {
    const frame = {
      event: 'error', error_kind: 'computer_unreachable', error_code: 'timeout',
      computer_id: 'comp-mac', computer_name: 'mini', run_id: 'run-2',
    };
    expect(readStreamFailure(frame, '', null, 'ws-1', t)).toMatchObject({
      kind: 'computer_unreachable', computer: { code: 'timeout', id: 'comp-mac', name: 'mini' }, runId: 'run-2',
    });
  });
});

describe('readStreamFailure: a limit of the plan', () => {
  it("says the quota service's words, with where that limit is lifted, as a limit and not a failure", () => {
    const frame = { event: 'error', error_type: 'plan_limit', limit_type: 'computer_credit_limit', run_id: 'run-1' } as never;
    expect(readStreamFailure(frame, 'No credits.', null, 'ws-1', t)).toEqual({
      ...buildRateLimitError({ type: 'computer_credit_limit', message: 'No credits.' }, t), ruleStop: { kind: 'limit' }, runId: 'run-1',
    });
  });
});
