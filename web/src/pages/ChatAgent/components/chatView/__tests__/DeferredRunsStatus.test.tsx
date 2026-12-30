import { fireEvent, render, screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { DeferredRunsStatus } from '../DeferredRunsStatus';

it('offers a retry when the runs could not be read', () => {
  const retry = vi.fn();
  render(<DeferredRunsStatus runs={{ reading: false, failed: true, retry }} />);
  expect(screen.getByRole('alert')).toBeInTheDocument();
  fireEvent.click(screen.getByRole('button'));
  expect(retry).toHaveBeenCalledOnce();
});
