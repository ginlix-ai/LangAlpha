import { act, renderHook } from '@testing-library/react';
import i18n from 'i18next';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { formatBarVolume, useChartLocalization } from '../chartLocale';

afterEach(async () => { await act(async () => { await i18n.changeLanguage('en-US'); }); });

describe('useChartLocalization', () => {
  it("draws a live chart's dates and volume axis in the app's language and follows a switch", async () => {
    const chart = vi.fn();
    const volume = vi.fn();
    const axis = () => volume.mock.lastCall![0].priceFormat.formatter(64_840_000);
    renderHook(() => useChartLocalization({ current: { applyOptions: chart } as never }, { current: { applyOptions: volume } as never }));
    expect(chart).toHaveBeenLastCalledWith({ localization: { locale: 'en-US', dateFormat: "dd MMM 'yy" } });
    expect(axis()).toBe('64.84M');

    await act(async () => { await i18n.changeLanguage('zh-CN'); });
    expect(chart).toHaveBeenLastCalledWith({ localization: { locale: 'zh-CN', dateFormat: 'yyyy年MM月dd日' } });
    expect(axis()).toBe('6484万');
  });
});

describe('formatBarVolume', () => {
  it('prints a small volume in full, a fraction of a coin included', () => {
    expect(formatBarVolume(812, 'en-US')).toBe('812');
    expect(formatBarVolume(0, 'en-US')).toBe('0');
    expect(formatBarVolume(1.6, 'en-US')).toBe('1.6');
    expect(formatBarVolume(0.0034, 'zh-CN')).toBe('0.0034');
    expect(formatBarVolume(3_650_800, 'en-US')).toBe('3.65M');
    expect(formatBarVolume(1500, 'en-US')).toBe('1.5K');
    expect(formatBarVolume(1500, 'zh-CN')).toBe('1500');
  });
});
