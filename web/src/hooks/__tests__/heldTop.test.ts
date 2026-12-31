import { describe, expect, it } from 'vitest';
import { renderHook } from '@testing-library/react';
import { heldTop, useHeldTop } from '../useHeldTop';

describe('heldTop', () => {
  it('opens a little above the middle', () => {
    expect(heldTop(null, 400, 900)).toBe(200);
  });

  it('keeps its top edge as the panel grows and shrinks', () => {
    expect(heldTop(200, 600, 900)).toBe(200);
    expect(heldTop(200, 100, 900)).toBe(200);
  });

  it('gives ground only for a panel that would run past the window', () => {
    expect(heldTop(200, 750, 900)).toBe(900 - 16 - 750);
    expect(heldTop(200, 2000, 900)).toBe(16);
  });
});

describe('useHeldTop', () => {
  it('stands the panel in its place as it mounts, before anything is observed', () => {
    const panel = document.createElement('div');
    Object.defineProperty(panel, 'offsetHeight', { value: 400 });
    const { result } = renderHook(() => useHeldTop(true));
    const release = result.current(panel);
    expect(panel.style.top).toBe(`${heldTop(null, 400, window.innerHeight) + 200}px`);
    release?.();
  });
});
