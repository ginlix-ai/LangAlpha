/**
 * One card that throws stands down to its call's generic row, and the cards
 * beside it still draw. A new card in its place renders again, and a chunk a
 * deploy deleted still reaches the stale-build boundary.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, within } from '@testing-library/react';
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

/** A pill card (`message_delivery` is drawn as one) that throws on a
 *  `broken` artifact. */
function DeliveryPill({ artifact }: { artifact: Record<string, unknown> }): React.ReactElement {
  if (artifact.broken) throw new Error('pill cannot read this artifact');
  return <button type="button" data-testid="pill" />;
}

/** `broken_pill` is a pill-type artifact its card cannot read. */
const artifactOf = (type: string): Record<string, unknown> => (
  type === 'broken_pill' ? { type: 'message_delivery', broken: true } : { type }
);

vi.mock('../../charts/InlineArtifactCards', async (orig) => ({
  ...(await orig<Record<string, unknown>>()),
  isInlineArtifactReady: () => true,
  INLINE_ARTIFACT_MAP: {
    quote: () => <div data-testid="quote" />,
    broken: Broken,
    message_delivery: DeliveryPill,
  },
}));

let consoleError: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  // React reports every caught render error on the console.
  consoleError = vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => consoleError.mockRestore());

const toolNameOf = (type: string): string => (type.startsWith('broken') ? 'pack_tool' : 'get_quote');

const proc = (id: string, type: string, order: number) => ({
  toolName: toolNameOf(type),
  toolCall: { id, name: 'x', args: {} },
  toolCallResult: { artifact: artifactOf(type) },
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
  type: 'tool_call', id, toolCallId: id, toolName: toolNameOf(type),
  toolCall: { args: {} }, toolCallResult: { artifact: artifactOf(type) }, isComplete: true, _liveState: 'completed',
});

/** The pills a strip draws, and whether the fallback row in it sits on a line
 *  of its own: the strip's child, or that child's only content, marked as a
 *  fallback, which ActivityBlock.css gives the strip's full width. */
function pillStrip(container: HTMLElement): { pills: number; fallbackOwnLine: boolean } {
  const strip = container.querySelector<HTMLElement>('[data-pill-row]');
  expect(strip).not.toBeNull();
  const fallback = within(strip!).getByTestId('fallback-row').closest('[data-card-fallback]');
  const item = Array.from(strip!.children).find((child) => fallback && child.contains(fallback));
  return {
    pills: within(strip!).queryAllByTestId('pill').length,
    fallbackOwnLine: !!fallback && (item === fallback || (item?.children.length === 1 && item.firstElementChild === fallback)),
  };
}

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

  it('draws a throwing pill in a compact strip as its call row on a line of its own', () => {
    const { container } = renderSegments(['message_delivery', 'broken_pill', 'message_delivery']);
    expect(pillStrip(container)).toEqual({ pills: 2, fallbackOwnLine: true });
  });

  it('draws a throwing pill in an activity block strip as its call row on a line of its own', () => {
    const { container } = render(
      <ActivityBlock
        items={[chartItem('p1', 'message_delivery'), chartItem('p2', 'broken_pill'), chartItem('p3', 'message_delivery')]}
        isStreaming={false}
      />,
    );
    expect(pillStrip(container)).toEqual({ pills: 2, fallbackOwnLine: true });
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
