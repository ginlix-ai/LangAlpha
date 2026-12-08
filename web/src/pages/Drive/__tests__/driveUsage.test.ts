// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { DriveUsage } from '@/types/drive';
import { roomLeft, usageAfter } from '../driveUsage';

const usage = (over: Partial<DriveUsage> = {}): DriveUsage => ({
  bytes: 300, entries: 1, max_bytes: 1000, pool_bytes: null, max_entries: 10, max_file_bytes: 100, ...over,
});

describe('room left under the allowance', () => {
  it('counts a personal space\'s own bytes', () => {
    expect(roomLeft(usage())).toBe(700);
    expect(usageAfter(usage(), 50)).toEqual(usage({ bytes: 350 }));
  });

  it('counts what all of an organization\'s spaces hold, for a shared space', () => {
    expect(roomLeft(usage({ pool_bytes: 900 }))).toBe(100);
    expect(usageAfter(usage({ pool_bytes: 900 }), 50)).toEqual(usage({ bytes: 350, pool_bytes: 950 }));
  });

  it('is none past a full allowance, and null with no cap', () => {
    expect(roomLeft(usage({ pool_bytes: 1200 }))).toBe(0);
    expect(roomLeft(usage({ max_bytes: null }))).toBeNull();
  });
});
