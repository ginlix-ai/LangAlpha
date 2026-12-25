// @vitest-environment node
import { describe, it, expect } from 'vitest';
import i18n from 'i18next';
import { parseErrorMessage } from '../parseErrorMessage';

const t = i18n.getFixedT('en-US');

describe('parseErrorMessage — rate limit passthrough', () => {
  it('passes through "Daily credit limit" without redundant prefix', () => {
    const result = parseErrorMessage('Daily credit limit reached (80/100 credits). Resets at midnight UTC.', t);
    expect(result.title).toBe('Daily credit limit reached (80/100 credits). Resets at midnight UTC.');
    expect(result.detail).toBeNull();
  });

  it('passes through "Active workspace limit" without redundant prefix', () => {
    const result = parseErrorMessage('Active workspace limit reached (3/3).', t);
    expect(result.title).toBe('Active workspace limit reached (3/3).');
    expect(result.detail).toBeNull();
  });

  // "Too many concurrent requests" never enters the rate-limit branch
  // (outer regex matches "too many requests", not "too many concurrent"),
  // so no passthrough guard is needed — it falls through to the short-string fallback.

  it('wraps generic rate limit messages with "Rate limit exceeded" title', () => {
    const result = parseErrorMessage('You exceeded your current quota', t);
    expect(result.title).toBe('Rate limit exceeded');
    expect(result.detail).toBe('You exceeded your current quota');
    expect(result.statusCode).toBe(429);
  });

  it('wraps "too many requests" with "Rate limit exceeded" title', () => {
    const result = parseErrorMessage('429 too many requests', t);
    expect(result.title).toBe('Rate limit exceeded');
    expect(result.detail).toBe('429 too many requests');
    expect(result.statusCode).toBe(429);
  });
});

describe('parseErrorMessage: the model SDKs\' wording', () => {
  it.each([
    'Error code: 400 - messages.0: text is empty',
    '400 messages.0: text is empty (request_id: req_1, path: /v1/messages, type: invalid_request_error)',
  ])('names the status and keeps the sentence: %s', (raw) => {
    expect(parseErrorMessage(raw, t)).toEqual({
      title: 'Error 400', detail: 'messages.0: text is empty', model: null, statusCode: 400,
    });
  });

  it('drops only the request facts, never the provider\'s own brackets', () => {
    expect(parseErrorMessage('Error code: 400 - Invalid field (parameter: temperature)', t).detail)
      .toBe('Invalid field (parameter: temperature)');
    expect(parseErrorMessage('429 Slow down (request_id: req_1, path: /v1/messages, type: rate_limit_error)', t))
      .toMatchObject({ title: 'Rate limit exceeded', detail: '429 Slow down' });
  });
});
