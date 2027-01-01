// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { SPX_CLOSES } from '@/pages/Login/spxSeries';

describe('SPX_CLOSES', () => {
  it('stays within a plausible index range for the decorative tape', () => {
    // A stray 0, a NaN or an extra digit would break the chart's autoscaling.
    expect(Math.min(...SPX_CLOSES)).toBeGreaterThan(1000);
    expect(Math.max(...SPX_CLOSES)).toBeLessThan(20000);
  });
});
