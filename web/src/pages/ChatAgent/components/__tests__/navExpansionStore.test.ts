import { beforeEach, describe, expect, it, vi } from 'vitest';

/** The store as a page load makes it, over what this device has kept. */
async function loaded() {
  vi.resetModules();
  delete (globalThis as Record<string, unknown>).__langalpha_nav_expansion__;
  return import('../navExpansionStore');
}
const kept = () => JSON.parse(localStorage.getItem('nav.botFolds') ?? 'null');

describe('the bot folds kept on this device', () => {
  beforeEach(() => localStorage.clear());

  it('takes over the folded bots an older build kept', async () => {
    localStorage.setItem('nav.foldedBots', '["b1", 7]');
    const { setBotFolded } = await loaded();
    setBotFolded('b2', false);
    expect(kept()).toEqual({ b1: true, b2: false });
    expect(localStorage.getItem('nav.foldedBots')).toBeNull();
  });

  it('reads past what is no fold', async () => {
    localStorage.setItem('nav.botFolds', '{"b1": false, "b2": "yes"}');
    (await loaded()).setBotFolded('b3', true);
    expect(kept()).toEqual({ b1: false, b3: true });
    localStorage.setItem('nav.botFolds', '{broken');
    (await loaded()).setBotFolded('b3', true);
    expect(kept()).toEqual({ b3: true });
  });
});
