/**
 * A file pill opens its file in the panel, which reads this computer. A call
 * that named another of the user's computers read or wrote that one's file,
 * so its pill opens the call instead of a namesake here.
 */
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { FileToolGroupRow } from '../FileToolGroupRow';
import { LinkActionsContext, NO_LINK_ACTIONS } from '../../../contexts/LinkActionsContext';
import type { ToolActivityItem } from '../activityTypes';

const read = (args: Record<string, unknown>): ToolActivityItem => ({
  type: 'tool_call', id: 'a', toolCallId: 'a', toolName: 'Read', _liveState: 'completed',
  toolCall: { args }, toolCallResult: { content: 'ok' },
});

describe('FileToolGroupRow', () => {
  it('keeps the snapshots of successive reads in order, even for one filename', () => {
    const onOpenFile = vi.fn();
    const snapshots = ['first', 'second'].map((id) => ({
      ...read({ file_path: 'charts/per_regime.png' }), id, toolCallId: id,
      toolCallResult: { artifact: { read_thumbnail: id } },
    }));
    renderWithProviders(<FileToolGroupRow items={snapshots} onOpenFile={onOpenFile} />);
    const images = screen.getAllByRole('img', { name: 'per_regime.png' });
    expect(images.map((img) => img.getAttribute('src'))).toEqual([
      'data:image/webp;base64,first', 'data:image/webp;base64,second',
    ]);
    fireEvent.click(images[1]);
    expect(onOpenFile).toHaveBeenCalledWith('charts/per_regime.png');
  });

  it('uses the same destination for each pill and snapshot in a mixed group', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    const url = 'https://example.com/chart.png';
    const items = ['charts/local.png', url, url, '.agents/drive/personal/notes/graph.png'].map((path, i) => ({
      ...read({ file_path: path }), id: String(i), toolCallId: String(i),
      toolCallResult: { artifact: { read_thumbnail: `snapshot-${i}` } },
    }));
    renderWithProviders(<FileToolGroupRow items={items} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />);
    const local = screen.getAllByTitle('Open in Workspace');
    expect(local).toHaveLength(2);
    local.forEach((button) => fireEvent.click(button));
    expect(onOpenFile.mock.calls).toEqual([['charts/local.png'], ['charts/local.png']]);

    const drive = screen.getAllByTitle('Open in Drive');
    expect(drive).toHaveLength(2);
    fireEvent.click(drive[1]);
    expect(onOpenFile).toHaveBeenLastCalledWith('.agents/drive/personal/notes/graph.png');

    const remote = screen.getAllByTitle('Tool Call');
    expect(remote).toHaveLength(3);
    remote.forEach((button) => fireEvent.click(button));
    expect(onToolCallClick.mock.calls).toEqual([[items[1]], [items[1]], [items[2]]]);
  });

  it('never fetches a preview from the path when a Read has no snapshot', () => {
    renderWithProviders(<FileToolGroupRow items={[
      read({ file_path: 'chart.png' }), read({ file_path: 'https://example.com/chart.png' }),
    ]} />);
    expect(screen.queryByRole('img')).toBeNull();
  });

  it('opens a file read on this computer', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    renderWithProviders(<FileToolGroupRow items={[read({ file_path: 'data/q3.csv' })]} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />);
    fireEvent.click(screen.getByRole('button', { name: 'q3.csv' }));
    expect(onOpenFile).toHaveBeenCalledWith('data/q3.csv');
    expect(onToolCallClick).not.toHaveBeenCalled();
  });

  it('opens the call, not a file here, for a read on another computer', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    const item = read({ file_path: 'data/q3.csv', computer: 'Studio Mac' });
    renderWithProviders(<FileToolGroupRow items={[item]} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />);
    fireEvent.click(screen.getByRole('button', { name: 'q3.csv' }));
    expect(onOpenFile).not.toHaveBeenCalled();
    expect(onToolCallClick).toHaveBeenCalledWith(item);
  });

  it('opens the call, not a Drive tab, for a Drive path where the reader has no Drive', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    const item = read({ file_path: '.agents/drive/personal/notes/m.md' });
    renderWithProviders(
      <LinkActionsContext value={{ ...NO_LINK_ACTIONS, drive: false }}>
        <FileToolGroupRow items={[item]} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />
      </LinkActionsContext>,
    );
    fireEvent.click(screen.getAllByRole('button').find((b) => /m\.md/.test(b.textContent ?? ''))!);
    expect(onOpenFile).not.toHaveBeenCalled();
    expect(onToolCallClick).toHaveBeenCalledWith(item);
  });

  // An earlier chat's memo read names the memo store's folder; those memos are in the Drive now.
  it('offers a memo an earlier chat read in the Drive', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    renderWithProviders(<FileToolGroupRow items={[read({ file_path: '.agents/user/memo/thesis.md' })]} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />);
    fireEvent.click(screen.getByTitle('Open in Drive'));
    expect(onOpenFile).toHaveBeenCalledWith('.agents/user/memo/thesis.md');
    expect(onToolCallClick).not.toHaveBeenCalled();
  });

  it('opens the call for a memo an earlier chat read where the reader has no Drive', () => {
    const onOpenFile = vi.fn();
    const onToolCallClick = vi.fn();
    const item = read({ file_path: '.agents/user/memo/thesis.md' });
    renderWithProviders(
      <LinkActionsContext value={{ ...NO_LINK_ACTIONS, drive: false }}>
        <FileToolGroupRow items={[item]} onOpenFile={onOpenFile} onToolCallClick={onToolCallClick} />
      </LinkActionsContext>,
    );
    fireEvent.click(screen.getByTitle('Tool Call'));
    expect(onOpenFile).not.toHaveBeenCalled();
    expect(onToolCallClick).toHaveBeenCalledWith(item);
  });
});
