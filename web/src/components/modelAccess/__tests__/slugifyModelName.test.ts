// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { slugifyModelName } from '../slugifyModelName';

describe('slugifyModelName', () => {
  it('lowercases and replaces spaces with dashes', () => {
    expect(slugifyModelName('Kimi k2.6')).toBe('kimi-k2.6');
  });

  it('keeps allowed special characters (. _ : / -)', () => {
    expect(slugifyModelName('gpt-4o.mini_pro:latest')).toBe('gpt-4o.mini_pro:latest');
    expect(slugifyModelName('openai/gpt-4o')).toBe('openai/gpt-4o');
  });

  it('strips disallowed characters (unicode, emoji, symbols)', () => {
    expect(slugifyModelName('Claude™ Haiku!')).toBe('claude-haiku');
    expect(slugifyModelName('gpt-4o ✨')).toBe('gpt-4o-');
  });

  it('collapses leading non-alphanumeric chars', () => {
    expect(slugifyModelName('   -k2.6')).toBe('k2.6');
    expect(slugifyModelName('...foo')).toBe('foo');
  });

  it('enforces 63-char max', () => {
    const input = 'a'.repeat(100);
    expect(slugifyModelName(input)).toBe('a'.repeat(63));
  });

  it('returns empty string when input has no alphanumerics', () => {
    expect(slugifyModelName('!!!')).toBe('');
    expect(slugifyModelName('   ')).toBe('');
  });

  it('passes already-slug input through unchanged', () => {
    expect(slugifyModelName('kimi-k2.6')).toBe('kimi-k2.6');
    expect(slugifyModelName('glm-5.1')).toBe('glm-5.1');
  });
});
