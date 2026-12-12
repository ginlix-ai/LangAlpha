import { describe, expect, it } from 'vitest';
import { webHref } from '../webHref';

describe('webHref', () => {
  it.each([
    'https://example.com/a?b=c',
    'http://example.com',
    '/api/v1/sec-proxy/document?url=x',
  ])('keeps the web address %s', (url) => {
    expect(webHref(url)).toBe(url);
  });

  it.each([
    'javascript:alert(1)',
    ' JavaScript:alert(1)',
    'data:text/html,<script>1</script>',
    'vbscript:x',
    'file:///etc/passwd',
    'ms-msdt:/id x',
    'http://[bad',
    '',
    null,
    undefined,
  ])('refuses %j', (url) => {
    expect(webHref(url)).toBeUndefined();
  });
});
