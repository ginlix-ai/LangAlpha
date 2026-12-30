import { beforeEach, describe, expect, it } from 'vitest';
import * as z from 'zod/mini';
import { loadPref, loadRsiPref, maPeriodsPref, savePref } from '../prefs';

describe('loadPref', () => {
  beforeEach(() => localStorage.clear());

  it('gives the fallback for a value of another shape, and keeps one that fits', () => {
    const averages = () => loadPref('maPeriods', maPeriodsPref, [20]);
    expect(averages()).toEqual([20]);
    // The last two are numbers the chart has no average for, or has once.
    for (const bad of [null, 'x', [42], [5, 5]]) {
      savePref('maPeriods', bad);
      expect(averages()).toEqual([20]);
    }
    for (const good of [[], [200, 5]]) {
      savePref('maPeriods', good);
      expect(averages()).toEqual(good);
    }
    savePref('selectedWorkspaceId', null);
    expect(loadPref('selectedWorkspaceId', z.nullable(z.string()), 'ws')).toBeNull();
  });
});

describe('loadRsiPref', () => {
  beforeEach(() => localStorage.clear());

  it('is off for a new user, and for one whose chart only saved the old default', () => {
    expect(loadRsiPref()).toEqual({ period: 14, shown: false });
    savePref('showRsi', true);
    savePref('rsiPeriod', 14);
    expect(loadRsiPref()).toEqual({ period: 14, shown: false });
  });

  it('keeps RSI for a user who had picked its period, unless they had hidden it', () => {
    savePref('rsiPeriod', 7);
    savePref('showRsi', true);
    expect(loadRsiPref()).toEqual({ period: 7, shown: true });
    savePref('showRsi', false);
    expect(loadRsiPref()).toEqual({ period: 7, shown: false });
  });

  it('goes by the saved choice once there is one', () => {
    savePref('rsiPeriod', 7);
    savePref('rsi', { period: 14, shown: true });
    expect(loadRsiPref()).toEqual({ period: 14, shown: true });
  });

  it('falls back field by field on a saved value it cannot read', () => {
    savePref('rsi', {});
    expect(loadRsiPref()).toEqual({ period: 14, shown: false });
    savePref('rsi', { period: 'x', shown: true });
    expect(loadRsiPref()).toEqual({ period: 14, shown: true });
    savePref('rsi', 'on');
    savePref('rsiPeriod', -3);
    expect(loadRsiPref()).toEqual({ period: 14, shown: false });
  });
});
