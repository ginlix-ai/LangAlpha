import { cleanup, fireEvent, render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createElement } from 'react';
import { ProjectedSegments } from '@/pages/ChatAgent/components/messageList/__tests__/projected';
import type { ContentSegmentRecord, ToolCallProcessRecord } from '@/pages/ChatAgent/components/messageList/types';

export const segments = [
  { type: 'tool_call', toolCallId: 't1', order: 0 },
  { type: 'text', content: 'Done.', order: 1 },
] as ContentSegmentRecord[];

/** The message as the transcript draws it, its steps opened with `opened`, React's generated ids numbered by first use. */
export function drawn(proc: ToolCallProcessRecord, { opened = false } = {}): string {
  const { container } = render(
    createElement(
      QueryClientProvider,
      { client: new QueryClient() },
      createElement(
        MemoryRouter,
        null,
        createElement(ProjectedSegments, {
          segments,
          reasoningProcesses: {},
          toolCallProcesses: { t1: proc },
          subagentTasks: {},
          isStreaming: false,
        }),
      ),
    ),
  );
  const summary = opened && container.querySelector<HTMLButtonElement>('[aria-controls^="activity-timeline"]');
  if (summary) fireEvent.click(summary);
  const seen = new Map<string, string>();
  const html = container.innerHTML.replace(/_r_[0-9a-z]+_/g, (id) => {
    if (!seen.has(id)) seen.set(id, `<id${seen.size}>`);
    return seen.get(id)!;
  });
  cleanup();
  return html;
}
