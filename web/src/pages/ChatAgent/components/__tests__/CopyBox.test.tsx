/** The Copied mark holds its full time from the last copy, not the first. */
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { CopyBox } from '../CopyBox';

vi.mock('@/lib/clipboard', () => ({ copyText: vi.fn(() => Promise.resolve()) }));
beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

it('restarts the mark on a second copy', async () => {
  render(<CopyBox text="la status" label="the command" />);
  const press = () => act(async () => { fireEvent.click(screen.getByRole('button')); });
  const pass = (ms: number) => act(() => { vi.advanceTimersByTime(ms); });
  await press();
  pass(1000);
  await press();
  pass(1000);
  expect(screen.getByRole('button')).toHaveTextContent('Copied');
  pass(500);
  expect(screen.getByRole('button')).toHaveTextContent('Copy');
  expect(screen.getByRole('button')).not.toHaveTextContent('Copied');
});
