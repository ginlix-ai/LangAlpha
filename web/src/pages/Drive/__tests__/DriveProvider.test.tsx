import { act, fireEvent, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { DriveProvider } from '../DriveProvider';
import { useDriveContext, type DriveContextValue } from '../driveContext';
import type { NameResult } from '../useDriveActions';

type Value = Omit<DriveContextValue, 'ask'>;

const entry = { id: 'e1', name: 'a.md', path: 'a.md', kind: 'file' } as DriveEntry;

function Asker() {
  const { ask } = useDriveContext();
  return (
    <>
      <button type="button" onClick={() => ask.rename(entry)}>ask rename</button>
      <button type="button" onClick={() => ask.newFolder('')}>ask folder</button>
    </>
  );
}

describe('DriveProvider: a question dropped while its answer is still sending', () => {
  it('leaves the question asked in the next space open when that answer lands', async () => {
    let land: (r: NameResult) => void = () => {};
    const rename = vi.fn(() => new Promise<NameResult>((r) => { land = r; }));
    const value = (ref: string) => ({
      here: { ref, title: 'Drive', spaces: [], several: false, orgName: '', manages: false },
      actions: { rename, mkdir: vi.fn(), setMemo: vi.fn(), moveInto: vi.fn() },
      host: 'page',
      fileCrumbs: false,
    }) as unknown as Value;
    const view = (ref: string) => <DriveProvider {...value(ref)}><Asker /></DriveProvider>;
    const { rerender } = renderWithProviders(view('sp-a'));

    fireEvent.click(screen.getByRole('button', { name: 'ask rename' }));
    const field = screen.getByRole('textbox');
    fireEvent.change(field, { target: { value: 'b.md' } });
    fireEvent.keyDown(field, { key: 'Enter' });
    expect(rename).toHaveBeenCalledWith(entry, 'b.md');

    // The space changes while the rename is sending, which drops its question,
    // and the person asks for a folder name in the new space.
    rerender(view('sp-b'));
    expect(screen.queryByRole('dialog')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'ask folder' }));
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    // The rename lands and its dialog closes the question it was opened for,
    // which is gone already; the folder name is another question.
    await act(async () => { land({ ok: true, path: 'b.md' }); });
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByRole('textbox')).toHaveValue('');
  });
});
