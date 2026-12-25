// @vitest-environment node
import { describe, expect, it, vi } from 'vitest';

const { load } = vi.hoisted(() => ({ load: vi.fn() }));
vi.mock('virtual:packs/filePanel', () => ({
  default: [{ pack: 'runs', part: { tabs: {}, bodies: {}, sources: [{ kind: 'chart', name: 'backtest', load }] } }],
}));

import { loadTabFeed, TabFeedNotFound, tabSource, TabSourceMissing } from '../tabSources';

describe('what a pack serves to a tab kind', () => {
  it('is found by the kind and its name while its pack is offered', () => {
    expect(tabSource('chart', 'backtest')?.load).toBe(load);
    expect(tabSource('chart', 'backtest', { has: (pack) => pack !== 'runs' })).toBeUndefined();
    expect(tabSource('chart', 'nothing')).toBeUndefined();
    // Another kind's sources are its own, whatever they are called.
    expect(tabSource('table' as 'chart', 'backtest')).toBeUndefined();
  });

  it('is asked with the ask\'s ref, workspace and signal, and handed over as it came', async () => {
    const answer = { anything: true };
    load.mockResolvedValueOnce(answer);
    const signal = new AbortController().signal;
    await expect(loadTabFeed('chart', { source: 'backtest', ref: 'run-12' }, { workspaceId: 'ws', signal })).resolves.toBe(answer);
    expect(load).toHaveBeenCalledWith('run-12', { workspaceId: 'ws', signal });
  });

  it('is refused where no offered pack serves it', async () => {
    await expect(loadTabFeed('chart', { source: 'nothing', ref: 'x' })).rejects.toBeInstanceOf(TabSourceMissing);
    await expect(loadTabFeed('chart', { source: 'backtest', ref: 'x' }, { offered: { has: () => false } })).rejects.toBeInstanceOf(TabSourceMissing);
  });

  it('says in its own words that it has nothing under a ref, or leaves them to the tab', async () => {
    load.mockRejectedValueOnce(new TabFeedNotFound('run-404', 'Run 404 has no replay'));
    await expect(loadTabFeed('chart', { source: 'backtest', ref: 'run-404' })).rejects.toMatchObject({ ref: 'run-404', message: 'Run 404 has no replay' });
    expect(new TabFeedNotFound('x')).toMatchObject({ message: 'Nothing under "x"', words: undefined });
  });
});
