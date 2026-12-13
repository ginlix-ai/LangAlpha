/**
 * The last diagnostics stay for the session: leaving the details and coming
 * back shows them again, and another machine's never show.
 */
import { describe, expect, it, vi } from 'vitest';
import { act, waitFor } from '@testing-library/react';

import { createTestQueryClient, renderHookWithProviders } from '@/test/utils';
import type { HelperDiagnostics } from '@/types/api';

vi.mock('../../utils/helperDiagnostics', async () => ({
  ...(await vi.importActual<object>('../../utils/helperDiagnostics')),
  collectDiagnostics: vi.fn(),
}));

import { collectDiagnostics } from '../../utils/helperDiagnostics';
import { useHelperDiagnostics } from '../useHelperDiagnostics';

const REPORT: HelperDiagnostics = {
  id: 'a', collected_at: '2026-12-08T14:00:10Z', checks: [{ name: 'clock', ok: true, failure: null }], log_tail: null,
};

describe('useHelperDiagnostics', () => {
  it('keeps the last answer for its machine once the details close', async () => {
    vi.mocked(collectDiagnostics).mockResolvedValue(REPORT);
    const queryClient = createTestQueryClient();
    const first = renderHookWithProviders(() => useHelperDiagnostics('c1'), { queryClient });
    expect(first.result.current.report).toBeNull();
    await act(() => first.result.current.ask.mutateAsync({ logs: false }));
    await waitFor(() => expect(first.result.current.report).toEqual(REPORT));
    first.unmount();
    const again = renderHookWithProviders(() => useHelperDiagnostics('c1'), { queryClient });
    expect(again.result.current.report).toEqual(REPORT);
    const other = renderHookWithProviders(() => useHelperDiagnostics('c10'), { queryClient });
    expect(other.result.current.report).toBeNull();
  });
});
