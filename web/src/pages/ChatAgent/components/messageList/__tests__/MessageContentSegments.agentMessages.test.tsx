/**
 * Sends in a row draw as one batch: blank text between them parts nothing,
 * prose does, and in a collapsed turn the hidden working between them does
 * not, while the unfolded transcript keeps that working between them.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { ProjectedSegments } from './projected';

vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => false }));
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));
vi.mock('../../Markdown', () => ({
  default: ({ content }: { content: string }) => <div data-testid="markdown-content">{content}</div>,
}));
// The slip and the group stand in for themselves: what is pinned here is how
// the sends are gathered, not how they draw.
vi.mock('../../agentMessages/AgentMessageGroup', () => ({
  AgentMessageGroup: ({ procs }: { procs: Array<{ toolCall?: { id?: string } }> }) => (
    <div data-testid="message-group">{procs.map((p) => p.toolCall?.id).join(',')}</div>
  ),
}));
vi.mock('../../agentMessages/AgentMessageSlip', () => ({
  AgentMessageSlip: ({ proc }: { proc: { toolCall?: { id?: string } } }) => (
    <div data-testid="message-slip">{proc.toolCall?.id}</div>
  ),
}));

type SegmentsProps = React.ComponentProps<typeof ProjectedSegments>;

const send = (id: string) => ({
  toolName: 'message_agent',
  toolCall: { id, name: 'message_agent', args: { to: 't', message: id } },
  toolCallResult: { content: 'Sent.', artifact: { status: 'sent' } },
  isComplete: true,
});
const sends = { a: send('a'), b: send('b'), c: send('c') };
const thought = { r1: { content: 'Now the second one', isReasoning: false, _completedAt: 1 } };

function show(segments: unknown[], fold: SegmentsProps['fold'] = 'unfolded') {
  render(
    <ProjectedSegments
      segments={segments as SegmentsProps['segments']}
      reasoningProcesses={thought as SegmentsProps['reasoningProcesses']}
      toolCallProcesses={sends as SegmentsProps['toolCallProcesses']}
      subagentTasks={{}}
      isStreaming={false}
      fold={fold}
      isTurnTail
    />,
  );
}

const call = (id: string, order: number) => ({ type: 'tool_call', toolCallId: id, order });

describe('MessageContentSegments: sends in a row', () => {
  it('gathers sends parted only by blank text into one group', () => {
    show([call('a', 0), { type: 'text', order: 1, content: '\n\n' }, call('b', 2), call('c', 3)]);
    expect(screen.getAllByTestId('message-group').map((el) => el.textContent)).toEqual(['a,b,c']);
    expect(screen.queryByTestId('message-slip')).toBeNull();
  });

  it('leaves a lone send, and sends parted by prose, as slips', () => {
    show([call('a', 0), { type: 'text', order: 1, content: 'Meanwhile' }, call('b', 2)]);
    expect(screen.getAllByTestId('message-slip').map((el) => el.textContent)).toEqual(['a', 'b']);
    expect(screen.queryByTestId('message-group')).toBeNull();
  });

  it('gathers sends across working the collapsed turn hides', () => {
    show([call('a', 0), { type: 'reasoning', order: 1, reasoningId: 'r1' }, call('b', 2), { type: 'text', order: 3, content: 'done.' }], 'collapsed');
    expect(screen.getAllByTestId('message-group').map((el) => el.textContent)).toEqual(['a,b']);
  });

  it('keeps the working between sends in the unfolded transcript', () => {
    show([call('a', 0), { type: 'reasoning', order: 1, reasoningId: 'r1' }, call('b', 2), { type: 'text', order: 3, content: 'done.' }]);
    expect(screen.getAllByTestId('message-slip').map((el) => el.textContent)).toEqual(['a', 'b']);
  });
});
