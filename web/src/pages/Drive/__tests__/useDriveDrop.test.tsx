import { act, renderHook } from '@testing-library/react';
import type React from 'react';
import { describe, expect, it, vi } from 'vitest';
import type { DriveEntry } from '@/types/drive';
import { useDriveDrop } from '../useDriveDrop';

const report = { id: 'e1', path: 'report.md', name: 'report.md', kind: 'file' } as DriveEntry;

/** A drag's data as one browser carries it between its windows. */
function carried() {
  const held = new Map<string, string>();
  return {
    get types() { return [...held.keys()]; },
    setData: (type: string, value: string) => void held.set(type.toLowerCase(), value),
    getData: (type: string) => held.get(type.toLowerCase()) ?? '',
    effectAllowed: 'none',
    dropEffect: 'none',
  };
}
const dragOf = (dataTransfer: ReturnType<typeof carried>) => (
  { dataTransfer, preventDefault: vi.fn(), stopPropagation: vi.fn() } as unknown as React.DragEvent
);
const listIn = (space: string, moveInto = vi.fn().mockResolvedValue(undefined)) => ({
  moveInto,
  drop: renderHook(() => useDriveDrop(space, '', [report], vi.fn(), moveInto, true)).result,
});

describe('useDriveDrop', () => {
  it('moves a row dropped on a folder of its own space', async () => {
    const data = carried();
    const { drop, moveInto } = listIn('sp-a');
    drop.current.sourceProps(report).onDragStart(dragOf(data));
    const over = dragOf(data);
    act(() => drop.current.targetProps('archive', 'row:archive', 'rows-and-files').onDragOver(over));
    expect(over.preventDefault).toHaveBeenCalled();
    await act(async () => drop.current.targetProps('archive', 'row:archive', 'rows-and-files').onDrop(dragOf(data)));
    expect(moveInto).toHaveBeenCalledWith(report, 'archive');
  });

  it("takes no row dragged from a window on another space, whose path names another file here", async () => {
    const data = carried();
    listIn('sp-a').drop.current.sourceProps(report).onDragStart(dragOf(data));
    const { drop, moveInto } = listIn('sp-b');
    const over = dragOf(data);
    act(() => drop.current.targetProps('archive', 'row:archive', 'rows-and-files').onDragOver(over));
    expect(over.preventDefault).not.toHaveBeenCalled();
    expect(drop.current.carriesRow(over)).toBe(false);
    await act(async () => drop.current.targetProps('archive', 'row:archive', 'rows-and-files').onDrop(dragOf(data)));
    expect(moveInto).not.toHaveBeenCalled();
  });
});
