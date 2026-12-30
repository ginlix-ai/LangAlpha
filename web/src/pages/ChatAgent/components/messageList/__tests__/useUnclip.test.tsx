import { renderHook } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { announceUnclip } from '../../../utils/anchoredToggle';
import { useUnclip } from '../useUnclip';

it('ends a tween still holding the bound, though the block is open already', () => {
  const clip = document.createElement('div');
  const cancel = vi.fn();
  clip.getAnimations = () => [{ cancel } as unknown as Animation];
  const setExpanded = vi.fn();
  renderHook(() => useUnclip({ current: clip }, true, setExpanded));
  announceUnclip(clip);
  expect(setExpanded).toHaveBeenCalledWith(true);
  expect(cancel).toHaveBeenCalledTimes(1);
});
