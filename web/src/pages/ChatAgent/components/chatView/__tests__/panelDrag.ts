import type { MouseEvent as ReactMouseEvent } from 'react';
import { act } from '@testing-library/react';
import type { useRightPanel } from '../useRightPanel';

export function container(width: number): HTMLDivElement {
  const el = document.createElement('div');
  Object.defineProperty(el, 'offsetWidth', { value: width });
  return el;
}

/** Drag the panel's divider, widening it by `by` pixels. */
export function drag(result: { current: ReturnType<typeof useRightPanel> }, by: number) {
  act(() => result.current.handleDividerMouseDown({ preventDefault: () => {}, clientX: 600 } as unknown as ReactMouseEvent));
  act(() => document.dispatchEvent(new MouseEvent('mousemove', { clientX: 600 - by })));
  act(() => document.dispatchEvent(new MouseEvent('mouseup')));
}
