import { beforeEach, describe, expect, it, vi } from 'vitest';

/** The display options as a page load reads them, over what this device has kept. */
async function loaded(saved: unknown) {
  localStorage.setItem('nav.display', typeof saved === 'string' ? saved : JSON.stringify(saved));
  vi.resetModules();
  return import('../navPrefs');
}

describe('the saved display options', () => {
  beforeEach(() => localStorage.clear());

  it('come back as they were set', async () => {
    const set = {
      workspaceLimit: 5, threadPageSize: 20, orderBy: 'name', botThreadsIn: 'both',
      botThreadsOrder: 'created', botThreadsOpen: false, foldedSections: ['shared'],
    } as const;
    (await loaded({})).setNavPrefs(set);
    const again = await loaded(localStorage.getItem('nav.display'));
    expect(again.getNavPrefs()).toEqual(set);
  });

  it('fall back one by one where a value is none of the choices', async () => {
    const { getNavPrefs, NAV_PREFS_DEFAULTS } = await loaded({
      workspaceLimit: 0, threadPageSize: 2.5, orderBy: 'size', botThreadsIn: 3,
      botThreadsOrder: null, botThreadsOpen: 'no', foldedSections: 'bots',
    });
    expect(getNavPrefs()).toEqual(NAV_PREFS_DEFAULTS);
    expect((await loaded({ workspaceLimit: 'some', orderBy: 'name' })).getNavPrefs())
      .toEqual({ ...NAV_PREFS_DEFAULTS, orderBy: 'name' });
  });

  it.each(['null', '[]', '{bad'])('start over from %s', async (raw) => {
    const { getNavPrefs, NAV_PREFS_DEFAULTS } = await loaded(raw);
    expect(getNavPrefs()).toEqual(NAV_PREFS_DEFAULTS);
  });

  it('take over the switch that listed bot threads in their workspace only', async () => {
    expect((await loaded({ groupBotThreads: false })).getNavPrefs().botThreadsIn).toBe('workspace');
    expect((await loaded({ groupBotThreads: true })).getNavPrefs().botThreadsIn).toBe('bot');
    expect((await loaded({ groupBotThreads: false, botThreadsIn: 'both' })).getNavPrefs().botThreadsIn).toBe('both');
  });

  it('keep only the sections there are', async () => {
    expect((await loaded({ foldedSections: ['shared', 'gone', 'bots'] })).getNavPrefs().foldedSections)
      .toEqual(['bots', 'shared']);
  });
});
