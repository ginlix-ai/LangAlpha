import { renderHook, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { useClientSystem } from '../clientSystem';

function on(platform: string, platformVersion?: string) {
  vi.stubGlobal('navigator', {
    platform,
    maxTouchPoints: 0,
    ...(platformVersion ? { userAgentData: { platform, getHighEntropyValues: () => Promise.resolve({ platformVersion }) } } : {}),
  });
}

afterEach(() => vi.unstubAllGlobals());

describe('useClientSystem', () => {
  it.each([
    ['macOS', '15.4.1', 'macOS 15.4'],
    ['Windows', '15.0.0', 'Windows 11'],
    ['Windows', '10.0.0', 'Windows 10'],
    ['Windows', '0.1.0', 'Windows'],
  ])('names %s %s as %s', async (platform, version, named) => {
    on(platform, version);
    const { result } = renderHook(() => useClientSystem());
    await waitFor(() => expect(result.current).toBe(named));
  });

  it('gives the name alone where the browser tells no version, and nothing elsewhere', () => {
    on('MacIntel');
    expect(renderHook(() => useClientSystem()).result.current).toBe('macOS');
    on('Linux x86_64');
    expect(renderHook(() => useClientSystem()).result.current).toBeNull();
  });
});
