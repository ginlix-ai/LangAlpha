/** A call's row reads as running, and opens the call, for as long as the call is out. */
import { fireEvent, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import ActivityBlock from '../../ActivityBlock';
import type { ActivityItem } from '../activityTypes';
import { projectContent } from '../contentProjection';

/** What the row of a call made `createdAt` draws from while its turn runs. */
function itemsOf(toolName: string, args: Record<string, unknown>, createdAt: number | undefined): ActivityItem[] {
  const { blocks } = projectContent({
    segments: [{ type: 'tool_call', toolCallId: 'c1', order: 1 }],
    reasoningProcesses: {},
    toolCallProcesses: { c1: { toolName, toolCall: { id: 'c1', args }, isInProgress: true, isComplete: false, _createdAt: createdAt } },
    // A drop mid-call leaves it on a bubble no longer streaming.
    isStreaming: false,
  });
  return blocks.flatMap((block) => (block.type === 'activity' ? block.items : []));
}

describe('a running call', () => {
  it.each([
    ['ten minutes in', Date.now() - 600_000],
    ['replayed by a reconnect', 1],
    ['in a subagent, which stamps no time', undefined],
  ])('still reads as running %s', (_when, createdAt) => {
    expect(itemsOf('Bash', { command: 'sleep 900' }, createdAt)).toMatchObject([{ _liveState: 'active' }]);
  });

  it.each(['inline', 'folded', 'expanded'] as const)('opens from its row (%s)', (presentation) => {
    const onToolCallClick = vi.fn();
    const items = itemsOf('WebFetch', { url: 'https://example.com/a' }, Date.now());
    renderWithProviders(<ActivityBlock items={items} isStreaming presentation={presentation} onToolCallClick={onToolCallClick} />);
    fireEvent.click(screen.getByRole('button', { name: /example\.com/ }));
    expect(onToolCallClick).toHaveBeenCalledWith(expect.objectContaining({ id: 'c1' }));
  });

  it.each([['Write', false], ['Edit', true]])('a %s opens its file only once there is one', (toolName, opensFile) => {
    const onToolCallClick = vi.fn();
    const onOpenFile = vi.fn();
    renderWithProviders(<ActivityBlock items={itemsOf(toolName, { file_path: 'work/new.md' }, Date.now())} isStreaming presentation="folded" onToolCallClick={onToolCallClick} onOpenFile={onOpenFile} />);
    fireEvent.click(screen.getByRole('button', { name: /new\.md/ }));
    expect(onOpenFile).toHaveBeenCalledTimes(opensFile ? 1 : 0);
    expect(onToolCallClick).toHaveBeenCalledTimes(opensFile ? 0 : 1);
  });
});
