import { act } from '@testing-library/react';
import type { ReactElement } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { restoreTrash, trashEntry } from '@/api/drive';
import { toast } from '@/components/ui/use-toast';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { useDriveActions } from '../useDriveActions';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  trashEntry: vi.fn(),
  restoreTrash: vi.fn(),
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

beforeEach(() => vi.resetAllMocks());

describe('useDriveActions: Undo on the toast of a file moved to the trash', () => {
  it('restores in the space the file was deleted in, after the person moved to another', async () => {
    vi.mocked(trashEntry).mockResolvedValue('t1');
    vi.mocked(restoreTrash).mockResolvedValue([]);
    let space = 'sp-a';
    const { result, rerender } = renderHookWithProviders(() => useDriveActions(space, null, () => {}));
    await act(() => result.current.trash({ id: 'e1', path: 'a.md', name: 'a.md', kind: 'file' } as DriveEntry));
    expect(trashEntry).toHaveBeenCalledWith('sp-a', 'a.md');
    const undo = vi.mocked(toast).mock.calls[0][0].action as ReactElement<{ onClick: () => void }>;

    space = 'sp-b';
    rerender();
    await act(async () => undo.props.onClick());
    expect(restoreTrash).toHaveBeenCalledWith('sp-a', 't1');
  });
});
