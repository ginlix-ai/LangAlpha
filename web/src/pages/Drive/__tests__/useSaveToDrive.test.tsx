/**
 * A workspace file copied into the person's Drive: its bytes read once, sent
 * to the folder picked, beside a file of its name rather than over it, and
 * told in toasts either way.
 */
import { act } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ApiError } from '@/api/client';
import { getSpaces, saveFile } from '@/api/drive';
import { beginDriveUpload } from '@/api/driveUploads';
import { toast } from '@/components/ui/use-toast';
import { runAuthResets } from '@/lib/authResets';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { useSaveToDrive } from '../useSaveToDrive';

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(),
  saveFile: vi.fn(),
}));
vi.mock('@/api/driveUploads', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/driveUploads')>()),
  beginDriveUpload: vi.fn(),
  cancelDriveUpload: vi.fn(),
}));
const loading = { dismiss: vi.fn(), update: vi.fn() };
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn(() => loading) }));

const entry = (path: string) => ({ id: path, path, name: path.split('/').pop(), kind: 'file' } as DriveEntry);
/** The server's refusal of a save over a path that holds a file. */
const exists = () => new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', { status: 409, data: { detail: { type: 'exists', message: 'Reports/q3 (2).csv already exists' } }, headers: {}, statusText: '' });

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getSpaces).mockResolvedValue([]);
  vi.mocked(beginDriveUpload).mockResolvedValue({ mode: 'single', max_bytes: 1_000_000 } as never);
  vi.mocked(saveFile).mockImplementation(async (_space, path) => entry(path));
});

function render(onOpenFolder: (folder: string) => void = vi.fn()) {
  return renderHookWithProviders(() => useSaveToDrive(onOpenFolder)).result;
}

describe('useSaveToDrive', () => {
  it('reads the bytes once and sends them to the folder picked, never over a file there', async () => {
    const read = vi.fn(async () => new TextEncoder().encode('a,b\n').buffer as ArrayBuffer);
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read, folder: 'Reports' }));

    expect(read).toHaveBeenCalledTimes(1);
    expect(beginDriveUpload).toHaveBeenCalledWith('personal', expect.objectContaining({ path: 'Reports/q3.csv', size: 4, if_none_match: true }));
    expect(saveFile).toHaveBeenCalledTimes(1);
    const [space, path, body, opts] = vi.mocked(saveFile).mock.calls[0];
    expect([space, path, opts?.ifNoneMatch]).toEqual(['personal', 'Reports/q3.csv', true]);
    expect(await (body as Blob).text()).toBe('a,b\n');
    expect(loading.dismiss).toHaveBeenCalled();
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ title: 'Saved q3.csv to Reports' }));
  });

  it('saves beside the files that have its name, as the server refuses each', async () => {
    vi.mocked(saveFile).mockImplementation(async (_space, path) => {
      if (path !== 'Reports/q3 (3).csv') throw exists();
      return entry(path);
    });
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read: async () => new ArrayBuffer(4), folder: 'Reports' }));

    expect(vi.mocked(saveFile).mock.calls.map(([, path]) => path)).toEqual(['Reports/q3.csv', 'Reports/q3 (2).csv', 'Reports/q3 (3).csv']);
    expect(vi.mocked(saveFile).mock.calls.every(([, , , opts]) => opts?.ifNoneMatch)).toBe(true);
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ title: 'Saved q3 (3).csv to Reports' }));
  });

  it('saves beside a folder that has its name', async () => {
    const isFolder = new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', { status: 409, data: { detail: { type: 'is_folder', message: 'Reports/q3.csv is a folder' } }, headers: {}, statusText: '' });
    vi.mocked(saveFile).mockImplementation(async (_space, path) => {
      if (path === 'Reports/q3.csv') throw isFolder;
      return entry(path);
    });
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read: async () => new ArrayBuffer(4), folder: 'Reports' }));

    expect(vi.mocked(saveFile).mock.calls.map(([, path]) => path)).toEqual(['Reports/q3.csv', 'Reports/q3 (2).csv']);
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ title: 'Saved q3 (2).csv to Reports' }));
  });

  it('opens the folder the copy landed in from its toast, the root named as the Drive', async () => {
    const onOpenFolder = vi.fn();
    const save = render(onOpenFolder);
    await act(() => save.current({ name: 'notes.md', read: async () => new ArrayBuffer(1), folder: '' }));

    const done = vi.mocked(toast).mock.calls.at(-1)![0] as { title: string; action: { props: { onClick: () => void } } };
    expect(done.title).toBe('Saved notes.md to Drive');
    done.action.props.onClick();
    expect(onOpenFolder).toHaveBeenCalledWith('');
  });

  it("says why a copy failed, in the server's words where the Drive has none", async () => {
    vi.mocked(saveFile).mockRejectedValue(new ApiError('Request failed with status code 400', 'ERR_BAD_REQUEST', { status: 400, data: { detail: { type: 'invalid', message: 'The file cannot be read' } }, headers: {}, statusText: '' }));
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read: async () => new ArrayBuffer(4), folder: 'Reports' }));

    expect(loading.dismiss).toHaveBeenCalled();
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({
      variant: 'destructive',
      title: 'Could not save q3.csv to Drive',
      description: 'The file cannot be read',
    }));
  });

  it('drops a copy whose account changed while its file was read, sending and saying nothing', async () => {
    const save = render();
    await act(() => save.current({
      name: 'q3.csv',
      read: async () => { runAuthResets(); return new ArrayBuffer(4); },
      folder: 'Reports',
    }));

    expect(beginDriveUpload).not.toHaveBeenCalled();
    expect(saveFile).not.toHaveBeenCalled();
    expect(loading.dismiss).toHaveBeenCalled();
    expect(toast).toHaveBeenCalledTimes(1);
  });

  it('stops trying names once the account changes, so no try goes out as the next one', async () => {
    vi.mocked(saveFile).mockImplementation(async () => { runAuthResets(); throw exists(); });
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read: async () => new ArrayBuffer(4), folder: 'Reports' }));

    expect(saveFile).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledTimes(1);
  });

  it('fails without sending when the file cannot be read', async () => {
    const save = render();
    await act(() => save.current({ name: 'q3.csv', read: async () => { throw new Error('Network Error'); }, folder: '' }));

    expect(beginDriveUpload).not.toHaveBeenCalled();
    expect(toast).toHaveBeenLastCalledWith(expect.objectContaining({ variant: 'destructive', title: 'Could not save q3.csv to Drive' }));
  });
});
