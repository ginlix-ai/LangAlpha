// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { timelineScale } from '../timelineScale';

const band = (lo: number, hi: number) => ({ lo, hi, label: '', muted: false });

describe('timelineScale', () => {
  it('spreads one account evenly', () => {
    const s = timelineScale(100, 300);
    expect([100, 150, 300].map(s.at)).toEqual([0, 0.25, 1]);
    expect(s.barAt(0.25)).toBe(150);
  });

  it('leaves stretches that are wide enough where their bars are', () => {
    const s = timelineScale(0, 100, [band(0, 60), band(70, 100)]);
    for (const bar of [0, 30, 60, 65, 70, 85, 100]) expect(s.at(bar)).toBeCloseTo(bar / 100);
  });

  it('gives a few days of one account room beside years of another', () => {
    const s = timelineScale(0, 1110, [band(0, 1098), band(1099, 1110)]);
    expect(s.bands[1].to).toBeCloseTo(1);
    expect(s.bands[1].to - s.bands[1].from).toBeCloseTo(0.2);
    // Every bar has a place of its own, in order, and the place leads back to it.
    for (let bar = 1; bar <= 1110; bar++) expect(s.at(bar)).toBeGreaterThan(s.at(bar - 1));
    for (const bar of [0, 500, 1098, 1099, 1105, 1110]) expect(Math.round(s.barAt(s.at(bar)))).toBe(bar);
  });

  it('gives an account on its first day a band, the playhead at its end', () => {
    const s = timelineScale(0, 1000, [band(0, 999), band(1000, 1000)]);
    expect(s.bands[1].to - s.bands[1].from).toBeCloseTo(0.2);
    expect(s.at(1000)).toBeCloseTo(1);
    expect(s.barAt(0.9)).toBe(1000);
  });

  it('gives an account whose only day is the window the whole strip, and two on one bar half each', () => {
    const one = timelineScale(7, 7, [band(7, 7)]);
    expect(one.bands).toEqual([{ from: 0, to: 1 }]);
    expect([one.at(7), one.barAt(0.3)]).toEqual([1, 7]);
    expect(timelineScale(7, 7, [band(7, 7), band(7, 7)]).bands).toEqual([{ from: 0, to: 0.5 }, { from: 0.5, to: 1 }]);
  });

  it('gives each of three accounts its fifth', () => {
    const s = timelineScale(0, 1000, [band(0, 980), band(981, 985), band(986, 1000)]);
    for (const b of s.bands) expect(b.to - b.from).toBeGreaterThanOrEqual(0.2 - 1e-9);
    expect(s.at(1000)).toBeCloseTo(1);
  });

  it('keeps to the strip with many stretches, or one outside the window', () => {
    const many = timelineScale(0, 1000, [band(0, 990), ...Array.from({ length: 5 }, (_, k) => band(991 + k, 991 + k))]);
    expect(many.at(1000)).toBeCloseTo(1);
    for (const b of many.bands) expect(b.to - b.from).toBeGreaterThan(0.08);
    const out = timelineScale(10, 20, [band(0, 5), band(12, 20)]);
    expect(out.at(10)).toBeGreaterThanOrEqual(0);
    expect(out.at(20)).toBeCloseTo(1);
  });
});
