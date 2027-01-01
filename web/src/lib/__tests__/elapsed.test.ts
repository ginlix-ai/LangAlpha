// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { formatClock, formatCountdown } from '../elapsed';

describe('formatClock', () => {
  it('reads minutes and seconds under an hour, hours past it', () => {
    expect(formatClock(0)).toBe('0:00');
    expect(formatClock(5_999)).toBe('0:05');
    expect(formatClock(258_000)).toBe('4:18');
    expect(formatClock(3_600_000 + 62_000)).toBe('1:01:02');
  });

  it('reads anything that is not a positive time as zero', () => {
    expect(formatClock(-4_000)).toBe('0:00');
    expect(formatClock(Number.NaN)).toBe('0:00');
  });
});

describe('formatCountdown', () => {
  it('counts down in minutes, and in hours past one', () => {
    expect(formatCountdown(90_000)).toBe('1:30');
    expect(formatCountdown(59_001)).toBe('1:00');
    expect(formatCountdown(3_725_000)).toBe('1:02:05');
    expect(formatCountdown(-5)).toBe('0:00');
  });
});
