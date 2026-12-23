import { beforeEach, describe, expect, it } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useTreeOpen } from '../useTreeInteraction';

const render = (narrow: boolean | null) =>
  renderHook(({ narrow: n }) => useTreeOpen('ws-1', n), { initialProps: { narrow } });

beforeEach(() => { localStorage.clear(); });

describe('useTreeOpen', () => {
  it.each([true, false])('shows a folder asked for before the panel was measured (narrow: %s)', (narrow) => {
    const { result, rerender } = render(null);
    act(() => result.current.setOpen(true));
    rerender({ narrow });
    expect(result.current.open).toBe(true);
  });

  it('greets a narrow panel with no sheet, and drops the one a wider panel left', () => {
    const { result, rerender } = render(null);
    rerender({ narrow: true });
    expect(result.current.open).toBe(false);
    act(() => result.current.setOpen(true));
    rerender({ narrow: false });
    rerender({ narrow: true });
    expect(result.current.open).toBe(false);
  });
});
