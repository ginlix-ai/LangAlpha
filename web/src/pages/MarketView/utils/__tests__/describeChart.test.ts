// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { describeChart, type ChartOnScreen } from '../describeChart';

const chart: ChartOnScreen = {
  symbol: 'NVDA', interval: '1day', style: 'hollow · session', span: { from: '2026-07-01', to: '2026-12-24' },
  scale: 'log', averages: ['MA100: 171.20'], rsi: { period: 7, value: 62 }, layers: ['60-day range', 'Gaps'], replay: null,
  lastBar: { open: 1, high: 4, low: 0.5, close: 2, volume: 1234567 },
};

describe('describeChart', () => {
  it('says what is drawn and which dates are on screen', () => {
    expect(describeChart(chart)).toBe([
      'Chart: NVDA, Daily', 'Chart mode: hollow · session', 'On screen: 2026-07-01 to 2026-12-24', 'Price scale: log',
      'Moving averages shown: MA100: 171.20', 'RSI(7): 62', 'Chart layers shown: 60-day range; Gaps',
      'Latest candle: O 1 H 4 L 0.5 C 2 Vol 1,234,567',
    ].join('\n'));
  });

  it('leaves out what is off, and says where a replay stops', () => {
    const text = describeChart({
      ...chart, interval: '5min', span: undefined, scale: 'normal', averages: [], rsi: null, layers: [],
      replay: { at: '2020-05-04', showFuture: false } as never,
    });
    expect(text.split('\n')).toEqual([
      'Chart: NVDA, 5min', 'Chart mode: hollow · session',
      'Bar replay: the chart stops at 2020-05-04; the bars after it are hidden, and the figures here are as of that bar.',
      'Latest candle: O 1 H 4 L 0.5 C 2 Vol 1,234,567',
    ]);
  });
});
