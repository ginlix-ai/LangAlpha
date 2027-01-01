// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { TFunction } from 'i18next';
import { isOwnFailure, orderFailureText, type FailedOrder } from '../failure';

const t = ((key: string) => key) as unknown as TFunction;
const KEY = 'toolArtifact:directTool.orderFailure';
const text = (failure: FailedOrder['failure'], status: FailedOrder['status'] = 'refused') =>
  orderFailureText(t, { status, failure });

describe('why an order failed', () => {
  it("is in the reader's language where the app stopped it", () => {
    const failure = { kind: 'policy', code: 'turn_replaced', message: 'the turn this order was proposed in was edited' };
    expect(text(failure)).toBe(`${KEY}.turnReplaced`);
    expect(isOwnFailure(failure)).toBe(true);
  });

  it.each([['reason_required', 'reasonRequired'], ['rationale_refused', 'rationaleRefused']])(
    'names what was missing from its rationale: %s', (code, key) => {
      const message = 'Refused: The user requires a written reason on every new order. The order was not sent.';
      expect(text({ kind: 'policy', code, message })).toBe(`${KEY}.${key}`);
    });

  it("is the brokerage's own words for a code spelled like ours", () => {
    const failure = { kind: 'vendor', code: 'not_found', message: 'No such order.' };
    expect(text(failure)).toBe('No such order.');
    expect(isOwnFailure(failure)).toBe(false);
  });

  it('is ours where the adapter wrote it for the brokerage', () => {
    const failure = { kind: 'vendor', code: 'nothing_queued', message: 'no queued exercise to cancel' };
    expect(text(failure, 'rejected_by_vendor')).toBe(`${KEY}.nothingQueued`);
  });

  it('is left unsaid where the brokerage gave none', () => {
    expect(text({ kind: 'vendor' }, 'rejected_by_vendor')).toBe('');
  });

  it.each([
    ['Refused: this order (buy 10 NVDA) was not approved, so it was not sent.', 'notApproved'],
    ["Refused: Could not verify the selected account's trading mode. The order was not sent.", 'accountUnverified'],
    ["Refused: 'qty' and 'quantity' name the same field; send one. The order was not sent.", 'unclearOrder'],
  ])('knows a refusal written before it had a code: %s', (message, key) => {
    expect(text({ kind: 'policy', message })).toBe(`${KEY}.${key}`);
    expect(text({ kind: 'vendor', message })).toBe(message);
  });

  it('says whether a call with no answer ever left', () => {
    expect(text({ kind: 'transport', message: 'ReadTimeout' }, 'unknown')).toBe(`${KEY}.noAnswer`);
    expect(text({ kind: 'transport', message: 'ConnectError' }, 'failed')).toBe(`${KEY}.notReached`);
  });

  it('keeps a sentence it does not know', () => {
    expect(text({ kind: 'policy', message: 'Refused: trading is off.' })).toBe('Refused: trading is off.');
    expect(text(null)).toBe('');
  });
});
