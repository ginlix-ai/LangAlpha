// @vitest-environment node
import { describe, it, expect } from 'vitest';

import { onlyInPlan } from '../utils/scopeTargets';

const LIVE = ['a', 'b', 'c'];

describe('onlyInPlan', () => {
  it('is empty when the row is already in that state', () => {
    expect(onlyInPlan(['b', 'c'], LIVE, new Set(['a']))).toEqual({});
  });

  it('switches on the chosen and off the rest, only where they differ', () => {
    expect(onlyInPlan(['a'], LIVE, new Set(['a']))).toEqual({ a: true, b: false, c: false });
    expect(onlyInPlan(['b', 'c'], LIVE, new Set(['c']))).toEqual({ a: false, c: true });
  });

  it('ignores markers of workspaces that are gone', () => {
    expect(onlyInPlan(['ghost'], LIVE, new Set(LIVE))).toEqual({});
  });
});
