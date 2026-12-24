import { describe, expect, it } from 'vitest';
import { BOTS_IN_SHARED_FEATURE, botsInSharedAccess } from '../useBotSeats';
import { isFeatureOffered } from '../useFeatures';
import type { FeatureState } from '@/types/api';

const flag = (enabled: boolean) => [{ key: BOTS_IN_SHARED_FEATURE, enabled } as FeatureState];

describe('who may read and who may use bots in shared workspaces', () => {
  it('lets a member with no bots of their own read, but not act', () => {
    // The deployment has it on (listed); off for the person, whose bots are off.
    expect(botsInSharedAccess(flag(false), true)).toEqual({ read: true, act: false });
  });

  it('lets a member with the feature on read and act', () => {
    expect(botsInSharedAccess(flag(true), true)).toEqual({ read: true, act: true });
  });

  it('gives nothing while the deployment has it off, which the server shows by leaving it out', () => {
    expect(botsInSharedAccess([], true)).toEqual({ read: false, act: false });
  });

  it('gives nothing outside shared workspaces, or before the flags are read', () => {
    expect(botsInSharedAccess(flag(true), false)).toEqual({ read: false, act: false });
    expect(botsInSharedAccess(undefined, true)).toEqual({ read: false, act: false });
  });

  it('reads a listed flag as offered whatever its value', () => {
    expect(isFeatureOffered(flag(false), BOTS_IN_SHARED_FEATURE)).toBe(true);
    expect(isFeatureOffered([], BOTS_IN_SHARED_FEATURE)).toBe(false);
    expect(isFeatureOffered(undefined, BOTS_IN_SHARED_FEATURE)).toBe(false);
  });
});
