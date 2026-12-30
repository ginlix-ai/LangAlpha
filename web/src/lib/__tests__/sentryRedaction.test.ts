// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { redactCapabilities, redactEvent } from '../sentry';

describe('redactCapabilities: a path that is its own credential leaves without it', () => {
  it.each([
    ['https://app.example/s/SHARE123', 'https://app.example/s/[redacted]'],
    ['/a/SHARE123/files', '/a/[redacted]/files'],
    ['https://app.example/shared/SHARE123?path=x', 'https://app.example/shared/[redacted]?path=x'],
    ['/api/v1/public/shared/SHARE123/files/read?path=x', '/api/v1/public/shared/[redacted]/files/read?path=x'],
    ['https://api.example/api/v1/wsfiles/g/GRANT1/data/a.csv', 'https://api.example/api/v1/wsfiles/g/[redacted]/data/a.csv'],
    ['/api/v1/artifacts/g/GRANT2/v/3/index.html', '/api/v1/artifacts/g/[redacted]/v/3/index.html'],
    ['/api/v1/workspaces/w1/share-links/CODE9', '/api/v1/workspaces/w1/share-links/[redacted]'],
    ['DELETE /api/v1/shared-with-me/CODE9 failed', 'DELETE /api/v1/shared-with-me/[redacted] failed'],
    ['https://app.example/drive?shared=1&link=CODE9&pane=1', 'https://app.example/drive?shared=1&link=[redacted]&pane=1'],
    ['/chat/t/t1?drive=shared%3D1%26link%3DCODE9', '/chat/t/t1?drive=[redacted]'],
    ['/drive?link=CODE9&shared=1', '/drive?link=[redacted]&shared=1'],
    ['"/chat/t/t1?drive=l%2569nk%3DCODE9%26shared%3D1&turn=2"', '"/chat/t/t1?drive=[redacted]&turn=2"'],
    ['GET /api/v1/wsfiles/g/GRANT1/x failed', 'GET /api/v1/wsfiles/g/[redacted]/x failed'],
    ['Failed to load https://app.example/s/SHARE123 (404)', 'Failed to load https://app.example/s/[redacted] (404)'],
    ['from /s/A1 to "/a/B2/files"', 'from /s/[redacted] to "/a/[redacted]/files"'],
  ])('%s', (input, expected) => {
    expect(redactCapabilities(input)).toBe(expected);
  });

  it.each([
    ['https://app.example/callback#access_token=eyJ.a.b&expires_in=3600&refresh_token=r1&type=invite',
      'https://app.example/callback#access_token=[redacted]&expires_in=3600&refresh_token=[redacted]&type=invite'],
    ['/auth/confirm#provider_token=p1&provider_refresh_token=p2', '/auth/confirm#provider_token=[redacted]&provider_refresh_token=[redacted]'],
    ['/auth/confirm?token_hash=h1&type=recovery', '/auth/confirm?token_hash=[redacted]&type=recovery'],
  ])('a session token in %s', (input, expected) => {
    expect(redactCapabilities(input)).toBe(expected);
  });

  it('leaves an ordinary path alone', () => {
    expect(redactCapabilities('/chat/t/abc/assets/s/x')).toBe('/chat/t/abc/assets/s/x');
    expect(redactCapabilities('/api/v1/threads/abc/feedback')).toBe('/api/v1/threads/abc/feedback');
  });
});

describe('redactEvent: an event leaves with no capability in it', () => {
  it('redacts the error text, the message, the address and the crumbs', () => {
    const out = redactEvent({
      message: 'Failed to load /api/v1/wsfiles/g/GRANT1/a.csv',
      exception: { values: [{ value: 'fetch https://app.example/s/SHARE123 failed' }] },
      request: { url: 'https://app.example/a/SHARE9' },
      breadcrumbs: [{ category: 'console', message: 'x' }, { category: 'fetch', data: { url: '/share-links/CODE1' } }],
    });
    expect(JSON.stringify(out)).not.toMatch(/GRANT1|SHARE123|SHARE9|CODE1/);
    expect(out.breadcrumbs).toHaveLength(1);
  });

  it('redacts a session token an auth link carried in its fragment, in the address and the crumbs', () => {
    const out = redactEvent({
      request: { url: 'https://app.example/callback#access_token=AT1&refresh_token=RT1' },
      breadcrumbs: [{ category: 'navigation', data: { from: '/', to: '/callback#access_token=AT1&refresh_token=RT1' } }],
    });
    expect(JSON.stringify(out)).not.toMatch(/AT1|RT1/);
  });
});

it('keeps the punctuation around a redacted link', () => {
  expect(redactCapabilities('(see https://app.example/s/SHARE1)')).toBe('(see https://app.example/s/[redacted])');
});
