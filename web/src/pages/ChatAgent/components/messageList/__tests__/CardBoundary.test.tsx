/**
 * One card that throws stands down to its call's generic row, and the cards
 * beside it still draw. A new card in its place renders again, and a chunk a
 * deploy deleted still reaches the stale-build boundary.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MessageContentSegments } from '../MessageContentSegments';
import ActivityBlock from '../../ActivityBlock';
import { CardBoundary } from '../CardBoundary';
import { StaleBuildBoundary } from '@/components/StaleBuildBoundary';
import { projectMessageContent } from '../contentProjection';
import { TranscriptDisplayContext } from '@/lib/transcriptDisplay';
import type { ActivityItem } from '../activityTypes';
import type { ContentSegmentRecord, MessageRecord } from '../types';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));
vi.mock('../../Markdown', () => ({
  default: ({ content }: { content: string }) => <div data-testid="text">{content}</div>,
}));
vi.mock('../ToolCallRow', () => ({
  ToolCallRow: ({ item }: { item: { toolName: string } }) => <div data-testid="fallback-row">{item.toolName}</div>,
  PreparingTimelineRow: () => null,
}));

function Broken(): React.ReactElement {
  throw new Error('card cannot read this artifact');
}

vi.mock('../../charts/InlineArtifactCards', async (orig) => ({
  ...(await orig<Record<string, unknown>>()),
  isInlineArtifactReady: () => true,
  INLINE_ARTIFACT_MAP: {
    quote: () => <div data-testid="quote" />,
    broken: Broken,
  },
}));

let consoleError: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  // React reports every caught render error on the console.
  consoleError = vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => consoleError.mockRestore());

const proc = (id: string, type: string, order: number) => ({
  toolName: type === 'broken' ? 'pack_tool' : 'get_quote',
  toolCall: { id, name: 'x', args: {} },
  toolCallResult: { artifact: { type } },
  order,
});

function renderSegments(types: string[]) {
  const toolCallProcesses: Record<string, unknown> = {};
  const segments = types.map((type, i) => {
    const id = `t${i}`;
    toolCallProcesses[id] = proc(id, type, i);
    return { type: 'tool_call', toolCallId: id, order: i };
  }) as ContentSegmentRecord[];
  const message = {
    id: 'a0', role: 'assistant', content: '', contentType: 'text', isStreaming: false,
    contentSegments: segments, reasoningProcesses: {}, toolCallProcesses,
  } as unknown as MessageRecord;
  return render(
    <TranscriptDisplayContext.Provider value={{ turnDisplay: 'lean', streamingMode: 'paragraph' }}>
      <MessageContentSegments
        segments={segments}
        contentProjection={projectMessageContent(message)}
        reasoningProcesses={{}}
        toolCallProcesses={toolCallProcesses as never}
        subagentTasks={{}}
      />
    </TranscriptDisplayContext.Provider>,
  );
}

const chartItem = (id: string, type: string): ActivityItem => ({
  type: 'tool_call', id, toolCallId: id, toolName: type === 'broken' ? 'pack_tool' : 'get_quote',
  toolCall: { args: {} }, toolCallResult: { artifact: { type } }, isComplete: true, _liveState: 'completed',
});

const STALE = () => new Error(`Failed to fetch dynamically imported module: ${window.location.origin}/assets/Card-a1b2c3d4.js`);

describe('card boundary', () => {
  it('draws a throwing compact card as its call row, and its siblings as cards', () => {
    renderSegments(['quote', 'broken', 'quote']);
    expect(screen.getAllByTestId('quote')).toHaveLength(2);
    expect(screen.getAllByTestId('fallback-row').map((n) => n.textContent)).toEqual(['pack_tool']);
  });

  it('draws a throwing chart in an activity block as its call row, and its siblings as charts', () => {
    render(
      <ActivityBlock
        items={[chartItem('c1', 'quote'), chartItem('c2', 'broken'), chartItem('c3', 'quote')]}
        isStreaming={false}
      />,
    );
    expect(screen.getAllByTestId('quote')).toHaveLength(2);
    expect(screen.getAllByTestId('fallback-row').map((n) => n.textContent)).toEqual(['pack_tool']);
  });

  it('renders nothing for a throwing card with no fallback', () => {
    const { container } = render(<CardBoundary resetKey="a"><Broken /></CardBoundary>);
    expect(container.innerHTML).toBe('');
  });

  it('renders again once the card in its place changes', () => {
    const { rerender } = render(
      <CardBoundary resetKey="a" fallback={<div data-testid="fallback" />}><Broken /></CardBoundary>,
    );
    expect(screen.getByTestId('fallback')).toBeTruthy();
    rerender(
      <CardBoundary resetKey="b" fallback={<div data-testid="fallback" />}><div data-testid="card" /></CardBoundary>,
    );
    expect(screen.getByTestId('card')).toBeTruthy();
    expect(screen.queryByTestId('fallback')).toBeNull();
  });

  it('keeps the fallback while the same card is still in its place', () => {
    const { rerender } = render(
      <CardBoundary resetKey="a" fallback={<div data-testid="fallback" />}><Broken /></CardBoundary>,
    );
    rerender(
      <CardBoundary resetKey="a" fallback={<div data-testid="fallback" />}><div data-testid="card" /></CardBoundary>,
    );
    expect(screen.getByTestId('fallback')).toBeTruthy();
  });

  it('passes a stale-build error on to the stale-build boundary', () => {
    function StaleCard(): React.ReactElement {
      throw STALE();
    }
    render(
      <StaleBuildBoundary variant="pane">
        <CardBoundary resetKey="a" fallback={<div data-testid="fallback" />}><StaleCard /></CardBoundary>
      </StaleBuildBoundary>,
    );
    expect(screen.queryByTestId('fallback')).toBeNull();
    expect(screen.getByRole('alert').textContent).toContain('common.staleBuild.blockedTitle');
  });
});
