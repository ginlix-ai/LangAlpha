import { act, renderHook } from '@testing-library/react';
import i18n from 'i18next';
import { afterEach, describe, expect, it } from 'vitest';
import { useChartAnnotations } from '../useChartAnnotations';

afterEach(async () => { await act(async () => { await i18n.changeLanguage('en-US'); }); });

describe('useChartAnnotations', () => {
  it("names the lines in the reader's language and redraws them when it changes", async () => {
    const lines = new Set<{ title: string }>();
    const series = {
      createPriceLine: (line: { title: string }) => { lines.add(line); return line; },
      removePriceLine: (line: { title: string }) => { lines.delete(line); },
    };
    const ref = { current: series as never };
    const quote = { yearHigh: 40.6, yearLow: 21.3, dayHigh: 25.06, dayLow: 24.28, previousClose: 24.46 };
    const targets = { targetHigh: 60, targetLow: 30, targetConsensus: 45 };
    const titles = () => [...lines].map((line) => line.title);

    renderHook(() => useChartAnnotations(ref, null, quote, targets, true, '1810.HK'));
    expect(titles()).toEqual(['52W High', '52W Low', 'Day High', 'Day Low', 'Prev Close', 'PT High', 'PT Low', 'PT Consensus']);

    await act(async () => { await i18n.changeLanguage('zh-CN'); });
    expect(titles()).toEqual(['52 周最高', '52 周最低', '日内最高', '日内最低', '昨收', '最高目标价', '最低目标价', '一致目标价']);
  });
});
