import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { useDeferredRuns } from '../useDeferredRuns';

describe('useDeferredRuns', () => {
  it('reads nothing for a transcript that is all there', () => {
    const read = vi.fn();
    const { result } = renderHook(() => useDeferredRuns('task:t', false, read));
    expect(read).not.toHaveBeenCalled();
    expect(result.current.reading).toBe(false);
  });

  it('stops on a failure until it is retried', async () => {
    const read = vi.fn().mockResolvedValueOnce(null).mockResolvedValue({ agentId: 'task:t' });
    const { result, rerender } = renderHook(({ deferred }) => useDeferredRuns('task:t', deferred, read), {
      initialProps: { deferred: true },
    });
    expect(result.current.reading).toBe(true);
    await waitFor(() => expect(result.current.failed).toBe(true));
    expect(read).toHaveBeenCalledOnce();
    act(() => result.current.retry());
    await waitFor(() => expect(read).toHaveBeenCalledTimes(2));
    rerender({ deferred: false });
    expect(result.current).toMatchObject({ reading: false, failed: false });
  });
});
