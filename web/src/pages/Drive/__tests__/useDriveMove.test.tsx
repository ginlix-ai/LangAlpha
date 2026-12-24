import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import type { ReactNode } from 'react';
import { MemoryRouter } from 'react-router';
import { useDriveMove } from '../useDriveMove';

const prefetch = vi.hoisted(() => vi.fn(() => new Promise<void>(() => {})));

vi.mock('@/hooks/useDrive', async (orig) => ({
  ...(await orig<typeof import('@/hooks/useDrive')>()),
  usePrefetchDriveList: () => prefetch,
}));

const wrapper = ({ children }: { children: ReactNode }) => <MemoryRouter initialEntries={['/drive?space=sp-team']}>{children}</MemoryRouter>;

describe('useDriveMove: the listing a move waits for', () => {
  beforeEach(() => {
    prefetch.mockClear();
  });

  it("is the folder's in the space the move goes to, not the one in view's folder of that name", () => {
    const { result } = renderHook(() => useDriveMove({ space: 'sp-team', at: { space: 'sp-team' }, mobile: false }), { wrapper });
    result.current({ space: null, dir: 'Research' }, '/drive?dir=Research');
    expect(prefetch).toHaveBeenLastCalledWith('personal', 'Research');
    result.current({ space: 'sp-other', dir: 'Notes' }, '/drive?space=sp-other&dir=Notes');
    expect(prefetch).toHaveBeenLastCalledWith('sp-other', 'Notes');
  });

  it('is in the space in view for a place that names none', () => {
    const { result } = renderHook(() => useDriveMove({ space: 'sp-team', at: { space: 'sp-team' }, mobile: false }), { wrapper });
    result.current({ dir: 'Coverage' }, '/drive?space=sp-team&dir=Coverage');
    expect(prefetch).toHaveBeenLastCalledWith('sp-team', 'Coverage');
  });
});
