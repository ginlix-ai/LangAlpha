// @vitest-environment node
/**
 * The composer's empty words: a bot's chat names the bot whether it is idle
 * or running, as an ordinary thread names neither.
 */
import { describe, expect, it } from 'vitest';
import { composerPlaceholder } from '../composerPlaceholder';

const t = (key: string, opts?: Record<string, unknown>) => (opts ? `${key}(${Object.values(opts).join(', ')})` : key);
const idle = { stopped: false, running: false, awaitingAnswer: false, subagentsRunning: false, botName: null, queueKeys: null };

describe('composerPlaceholder', () => {
  it("names the bot while its turn runs, as it does while idle", () => {
    expect(composerPlaceholder({ ...idle, botName: 'Ada' }, t)).toBe('bots:chat.placeholder(Ada)');
    expect(composerPlaceholder({ ...idle, botName: 'Ada', running: true }, t)).toBe('bots:chat.placeholderLoading(Ada)');
  });

  it('names the keys that queue a message, only where the reader has them', () => {
    const keys = { ...idle, queueKeys: '⌥↵' };
    expect(composerPlaceholder({ ...keys, running: true }, t)).toBe('chatView:chat.placeholderLoadingKeys(⌥↵)');
    expect(composerPlaceholder({ ...keys, running: true, botName: 'Ada' }, t)).toBe('bots:chat.placeholderLoadingKeys(Ada, ⌥↵)');
    expect(composerPlaceholder(keys, t)).toBeUndefined();
  });

  it('keeps an ordinary thread\'s words', () => {
    expect(composerPlaceholder(idle, t)).toBeUndefined();
    expect(composerPlaceholder({ ...idle, running: true }, t)).toBe('chatView:chat.placeholderLoading');
    expect(composerPlaceholder({ ...idle, stopped: true, botName: 'Ada' }, t)).toBe('chatView:chat.placeholderStopped');
    expect(composerPlaceholder({ ...idle, subagentsRunning: true }, t)).toBe('chatView:chat.placeholderSubagentsRunning');
  });
});
