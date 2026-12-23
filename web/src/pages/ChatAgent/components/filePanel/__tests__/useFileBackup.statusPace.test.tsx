import type { ReactNode } from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { renderHook, act } from '@testing-library/react';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';

import { backupWorkspaceFiles, getBackupStatus } from '../../../utils/api';
import { STATUS_EVERY_MS, useFileBackup } from '../useFileBackup';
import { usePanelWork } from '../usePanelWork';

vi.mock('../../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  getBackupStatus: vi.fn(),
  backupWorkspaceFiles: vi.fn(),
}));

const asked = vi.mocked(getBackupStatus);
const backedUp = vi.mocked(backupWorkspaceFiles);

function mount(filesBackup: boolean, files: { backed_up?: string[]; modified?: string[] } = {}) {
  asked.mockResolvedValue({ backed_up: [], modified: [], ...files, files_backup: filesBackup } as never);
  return render();
}

function render() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return renderHook(({ files }: { files: string[] }) => useFileBackup({ workspaceId: 'ws', work: usePanelWork(), files }), {
    wrapper,
    initialProps: { files: ['a.md'] },
  });
}

beforeEach(() => {
  vi.useFakeTimers();
  asked.mockReset();
  backedUp.mockReset();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('backup status as the file list changes', () => {
  it('asks at once, then once at the end of the window however often the list changes', async () => {
    const { rerender } = mount(true);
    await act(async () => {});
    expect(asked).toHaveBeenCalledTimes(1);

    rerender({ files: ['a.md', 'b.md'] });
    rerender({ files: ['a.md', 'b.md', 'c.md'] });
    await act(async () => {});
    expect(asked).toHaveBeenCalledTimes(1);

    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS); });
    expect(asked).toHaveBeenCalledTimes(2);
  });

  it('reads once at a time and applies the answer of a read the list has since outpaced', async () => {
    const answers: Array<(v: unknown) => void> = [];
    asked.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }) as never);
    const { rerender, result } = render();
    await act(async () => {});
    expect(asked).toHaveBeenCalledTimes(1);

    // A second automatic ask comes while the first scan is still running.
    rerender({ files: ['a.md', 'b.md'] });
    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS); });
    expect(asked).toHaveBeenCalledTimes(1);

    await act(async () => { answers[0]({ backed_up: ['a.md'], modified: [], files_backup: true }); });
    expect([...result.current.backedUpSet]).toEqual(['a.md']);
    expect(asked).toHaveBeenCalledTimes(2);

    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS * 2); });
    expect(asked).toHaveBeenCalledTimes(2);
  });

  it('drops a read still owed when the panel closes before the scan settles', async () => {
    const answers: Array<(v: unknown) => void> = [];
    asked.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }) as never);
    const { rerender, unmount } = render();
    await act(async () => {});
    rerender({ files: ['a.md', 'b.md'] });
    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS); });
    expect(asked).toHaveBeenCalledTimes(1);

    unmount();
    await act(async () => { answers[0]({ backed_up: [], modified: [], files_backup: true }); });
    // The owed read would walk the whole folder for a panel no longer shown.
    expect(asked).toHaveBeenCalledTimes(1);
  });

  it('stops asking once the computer does not back up', async () => {
    const { rerender, result } = mount(false);
    await act(async () => {});
    expect(result.current.backupOff).toBe(true);

    rerender({ files: ['a.md', 'b.md'] });
    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS * 3); });
    expect(asked).toHaveBeenCalledTimes(1);
  });

  it('marks no file while the computer does not back up, whatever an answer held', async () => {
    const { result } = mount(false, { backed_up: ['a.md'], modified: ['b.md'] });
    await act(async () => {});

    expect(result.current.backupOff).toBe(true);
    expect(result.current.backedUpSet.size).toBe(0);
    expect(result.current.modifiedSet.size).toBe(0);
  });
});

describe('a manual backup', () => {
  // The row says whether backups keep failing, and is otherwise fresh for
  // minutes: a notice the attempt cleared would stay without this read.
  // Read before the file markers, which walk the folder and may never answer.
  it.each([
    ['succeeds', () => backedUp.mockResolvedValue({ unsaved_count: 0 } as never), false],
    ['fails', () => backedUp.mockRejectedValue(new Error('down')), true],
  ])('reads the workspace row again when it %s', async (_outcome, arrange, failing) => {
    arrange();
    asked.mockResolvedValue({ backed_up: [], modified: [], files_backup: true } as never);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    const detail = queryKeys.workspaces.detail('ws');
    client.setQueryData(detail, { workspace_id: 'ws', files_backup_failing: !failing });
    const read = vi.fn(async () => ({ workspace_id: 'ws', files_backup_failing: failing }));
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(
      () => ({
        backup: useFileBackup({ workspaceId: 'ws', work: usePanelWork(), files: [] }),
        row: useQuery({ queryKey: detail, queryFn: read }),
      }),
      { wrapper },
    );
    await act(async () => {});
    expect(read).not.toHaveBeenCalled();
    asked.mockReturnValue(new Promise(() => {}));

    await act(async () => { await result.current.backup.handleBackup(); });
    expect(result.current.row.data).toEqual({ workspace_id: 'ws', files_backup_failing: failing });
    expect(result.current.backup.backingUp).toBe(false);
  });

  it('keeps a newer automatic answer over a backup\'s read that lands after it', async () => {
    backedUp.mockResolvedValue({ unsaved_count: 0 } as never);
    const answers: Array<(v: unknown) => void> = [];
    asked.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }) as never);
    const { rerender, result } = render();
    await act(async () => {});
    await act(async () => { answers[0]({ backed_up: [], modified: [], files_backup: true }); });

    await act(async () => { await result.current.handleBackup(); });
    const afterBackup = answers.length - 1;
    rerender({ files: ['a.md', 'b.md'] });
    await act(async () => { vi.advanceTimersByTime(STATUS_EVERY_MS); });
    const automatic = answers.length - 1;
    expect(automatic).toBeGreaterThan(afterBackup);

    await act(async () => { answers[automatic]({ backed_up: ['a.md', 'b.md'], modified: [], files_backup: true }); });
    await act(async () => { answers[afterBackup]({ backed_up: ['a.md'], modified: [], files_backup: true }); });

    expect([...result.current.backedUpSet].sort()).toEqual(['a.md', 'b.md']);
  });

  it('keeps the markers of the last backup when an earlier one\'s answer lands after them', async () => {
    backedUp.mockResolvedValue({ unsaved_count: 0 } as never);
    const answers: Array<(v: unknown) => void> = [];
    asked.mockImplementation(() => new Promise((resolve) => { answers.push(resolve); }) as never);
    const { result } = render();
    await act(async () => {});
    const first = answers.length;

    await act(async () => { await result.current.handleBackup(); });
    await act(async () => { await result.current.handleBackup(); });
    expect(answers.length).toBe(first + 2);

    await act(async () => { answers[first + 1]({ backed_up: ['a.md'], modified: [], files_backup: true }); });
    await act(async () => { answers[first]({ backed_up: [], modified: ['a.md'], files_backup: true }); });

    expect([...result.current.backedUpSet]).toEqual(['a.md']);
    expect([...result.current.modifiedSet]).toEqual([]);
  });

  it('has the panel on screen read the markers again when the backup was started before the reader left and came back', async () => {
    let finish: (v: unknown) => void = () => {};
    backedUp.mockImplementation(() => new Promise((resolve) => { finish = resolve; }) as never);
    asked.mockResolvedValue({ backed_up: [], modified: ['a.md'], files_backup: true } as never);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );
    const { result: work } = renderHook(() => usePanelWork());
    const open = () => renderHook(() => useFileBackup({ workspaceId: 'ws', work: work.current, files: ['a.md'] }), { wrapper });

    const left = open();
    await act(async () => {});
    act(() => { void left.result.current.handleBackup(); });
    left.unmount();

    const back = open();
    await act(async () => {});
    expect([...back.result.current.modifiedSet]).toEqual(['a.md']);

    asked.mockClear();
    asked.mockResolvedValue({ backed_up: ['a.md'], modified: [], files_backup: true } as never);
    await act(async () => { finish({ unsaved_count: 0 }); });
    back.rerender();
    await act(async () => {});

    expect([...back.result.current.backedUpSet]).toEqual(['a.md']);
    expect([...back.result.current.modifiedSet]).toEqual([]);
    // The panel that was left does not walk the folder too.
    expect(asked).toHaveBeenCalledTimes(1);
  });
});
