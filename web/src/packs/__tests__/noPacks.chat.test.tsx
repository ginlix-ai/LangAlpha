import { describe, it, expect, vi } from 'vitest';
import { cleanup, fireEvent, render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createElement } from 'react';
import { Wrench } from 'lucide-react';
import i18n from '@/i18n';

/**
 * A build that carries no pack: an old thread's market call and its artifact
 * draw as the plain tool row an unknown tool and type draw, its result opens
 * no market panel, and the chat's own cards and tool rows are unchanged.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatPanels', () => ({ default: [] }));
vi.mock('virtual:packs/chatTools', () => ({ default: [] }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));

import { ProjectedSegments } from '@/pages/ChatAgent/components/messageList/__tests__/projected';
import { projectMessageContent } from '@/pages/ChatAgent/components/messageList/contentProjection';
import type { ContentSegmentRecord, MessageRecord, ToolCallProcessRecord } from '@/pages/ChatAgent/components/messageList/types';
import {
  INLINE_ARTIFACT_MAP,
  INLINE_ARTIFACT_TOOLS,
  cardTargetOf,
  isInlineArtifactReady,
} from '@/pages/ChatAgent/components/charts/InlineArtifactCards';
import { artifactPanel } from '@/pages/ChatAgent/components/charts/panelArtifacts';
import { detailPanelWidth } from '@/pages/ChatAgent/components/filePanel/detailWidth';
import {
  getActiveLabel,
  getCompletedRowTitle,
  getCompletedSummary,
  getDisplayName,
  getToolIcon,
} from '@/pages/ChatAgent/components/toolDisplayConfig';

const t = i18n.t.bind(i18n) as unknown as Parameters<typeof getDisplayName>[1];
const QUOTE = { type: 'quote', symbol: 'ACME', quotes: [{ symbol: 'ACME', price: 1, change: 0.1, change_percent: 10 }] };

function settled(toolName: string, args: Record<string, unknown>, artifact: Record<string, unknown>): ToolCallProcessRecord {
  return {
    toolName,
    toolCall: { id: 't1', name: toolName, args },
    toolCallResult: { content: 'Result.', artifact },
    isInProgress: false,
    isComplete: true,
    order: 0,
  } as unknown as ToolCallProcessRecord;
}

const segments = [
  { type: 'tool_call', toolCallId: 't1', order: 0 },
  { type: 'text', content: 'Done.', order: 1 },
] as ContentSegmentRecord[];

/** The message drawn with its steps opened, React's generated ids numbered by first use. */
function drawn(proc: ToolCallProcessRecord): string {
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
  const summary = container.querySelector<HTMLButtonElement>('[aria-controls^="activity-timeline"]');
  if (summary) fireEvent.click(summary);
  const seen = new Map<string, string>();
  const html = container.innerHTML.replace(/_r_[0-9a-z]+_/g, (id) => {
    if (!seen.has(id)) seen.set(id, `<id${seen.size}>`);
    return seen.get(id)!;
  });
  cleanup();
  return html;
}

describe('the chat with no pack', () => {
  it('registers only its own cards and tool gates', () => {
    expect(Object.keys(INLINE_ARTIFACT_MAP).sort()).toEqual(['artifact_comment', 'automations', 'mcp_app', 'message_delivery', 'preview_url', 'thread_post', 'web_search']);
    expect([...INLINE_ARTIFACT_TOOLS].sort()).toEqual(['GetPreviewUrl', 'WebSearch', 'check_automations', 'create_automation']);
    expect(isInlineArtifactReady('get_quote', QUOTE)).toBe(false);
    expect(cardTargetOf(QUOTE)).toBeNull();
  });

  it("draws a market call's result as the row an unknown tool and type draw", () => {
    const market = drawn(settled('get_quote', { symbols: ['ACME'] }, QUOTE));
    expect(market).not.toContain('term-card');
    expect(market).toContain('get_quote');
    const unknown = drawn(settled('some_unknown_tool', { symbols: ['ACME'] }, { ...QUOTE, type: 'unknown_type' }));
    expect(market.replaceAll('get_quote', 'some_unknown_tool')).toBe(unknown);

    const message = {
      id: 'a0', role: 'assistant', content: 'Done.', contentType: 'text', contentSegments: segments,
      reasoningProcesses: {}, toolCallProcesses: { t1: settled('get_quote', {}, QUOTE) },
    } as unknown as MessageRecord;
    expect(projectMessageContent(message).blocks.map((b) => b.type)).not.toContain('compact_artifact');
  });

  it('opens no market panel, at the width any result opens at', () => {
    expect(artifactPanel(QUOTE)).toBeNull();
    expect(artifactPanel({ type: 'sec_filing', symbol: 'ACME' })).toBeNull();
    expect(artifactPanel({ type: 'automations', mode: 'list', automations: [], total: 0 })).not.toBeNull();
    const record = (type: string) => settled('get_x', {}, { type }) as Parameters<typeof detailPanelWidth>[0];
    expect(detailPanelWidth(record('sec_filing'))).toBe(650);
    expect(detailPanelWidth(record('company_overview'))).toBe(650);
    expect(detailPanelWidth(record('automations'))).toBe(480);
  });

  it("still draws the chat's own cards", () => {
    const search = drawn(settled('WebSearch', { query: 'acme' }, {
      type: 'web_search', query: 'acme', results: [{ title: 'Result 1', url: 'https://example1.com/page' }],
    }));
    expect(search).toMatch(/class="term-card"[\s\S]*Result 1/);
    const automations = drawn(settled('check_automations', {}, {
      type: 'automations', mode: 'list', total: 1,
      automations: [{ automation_id: 'a1', name: 'Morning check', status: 'active', trigger_type: 'cron', schedule: '0 9 * * 1-5' }],
    }));
    expect(automations).toMatch(/class="term-card"[\s\S]*Morning check/);
  });

  it("names a market tool's row as it names any tool it does not know", () => {
    for (const name of ['get_quote', 'manage_chart_layers', 'some_unknown_tool']) {
      const call = { args: { symbol: 'acme', symbols: ['ACME'], timeframe: '1hour' } };
      expect(getDisplayName(name, t)).toBe(name);
      expect(getToolIcon(name)).toBe(Wrench);
      expect(getActiveLabel(name, call, t)).toBe(`${name} processing...`);
      expect(getCompletedRowTitle(name, call, t)).toBe(name);
      expect(getCompletedSummary(name, call, t)).toBe('acme');
    }
  });
});
