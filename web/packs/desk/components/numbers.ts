import { createFormatter } from '@/lib/format';

/** Decimals a plan's levels are written with, so the board prints them as the plan did (3,745 vs 1.0743). */
export function decimalsOf(values: readonly number[]): number {
  let most = 0;
  for (const v of values) {
    const text = String(v);
    const dot = text.indexOf('.');
    if (dot >= 0) most = Math.max(most, text.length - dot - 1);
  }
  return Math.min(most, 5);
}

const byDecimals = new Map<number, (n: number, locale: string) => string>();

export function formatLevel(value: number, decimals: number, locale: string): string {
  let format = byDecimals.get(decimals);
  if (!format) {
    format = createFormatter({ minimumFractionDigits: decimals, maximumFractionDigits: decimals });
    byDecimals.set(decimals, format);
  }
  return format(value, locale);
}

const percent = createFormatter({ style: 'percent', maximumFractionDigits: 1, signDisplay: 'exceptZero' });

export function formatAway(fraction: number, locale: string): string {
  return percent(fraction, locale);
}

const rMultiple = createFormatter({ maximumFractionDigits: 1 });

export function formatR(value: number, locale: string): string {
  return `${rMultiple(value, locale)}R`;
}
