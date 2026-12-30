import { describe, it, expect } from 'vitest';

import { ApiError } from '../client';
import { apiErrorReason, formatApiErrorDetail } from '../errors';

/** What the client rejects with, which takes a structured detail's sentence as its own message. */
function refused(status: number, data: unknown) {
  return new ApiError(`Request failed with status code ${status}`, status < 500 ? 'ERR_BAD_REQUEST' : 'ERR_BAD_RESPONSE', {
    status,
    statusText: '',
    data,
    headers: {},
  });
}

describe('apiErrorReason', () => {
  it("gives a coded refusal's sentence, which the client also took as its message", () => {
    const err = refused(409, { detail: { code: 'turn_active', message: 'This workspace has work running.' } });
    expect(err.message).toBe('This workspace has work running.');
    expect(apiErrorReason(err)).toBe('This workspace has work running.');
  });

  it('gives a plain sentence and a validation list', () => {
    expect(apiErrorReason(refused(400, { detail: 'Provider not offered' }))).toBe('Provider not offered');
    expect(apiErrorReason(refused(422, { detail: [{ loc: ['body', 'name'], msg: 'Too long' }] }))).toBe('body.name: Too long');
  });

  it.each([
    ['no body', ''],
    ['no detail', {}],
    ['a detail with no sentence', { detail: { code: 'version_conflict' } }],
    ['an empty detail', { detail: '' }],
  ])('gives null for %s, where the client has only its own words', (_name, data) => {
    const err = refused(500, data);
    expect(apiErrorReason(err)).toBeNull();
    expect(formatApiErrorDetail(err)).toBe('Request failed with status code 500');
  });
});
