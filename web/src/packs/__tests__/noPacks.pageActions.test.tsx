import { describe, it, expect, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createElement, isValidElement, type ReactNode } from 'react';
import i18n from '@/i18n';

/**
 * A build that carries no pack: a page in the panel and a running app, in the
 * panel or as a card, offer no pin, and a preference reset saves back only
 * the look.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/filePanel', () => ({ default: [] }));
vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
const calls = vi.hoisted(() => [] as unknown[]);
vi.mock('@/api/user', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/user')>()),
  getPreferences: () => Promise.resolve({ other_preference: { theme: 'dark', custom_dashboards: { list: [], current: null } } }),
  clearPreferences: () => {
    calls.push('clear');
    return Promise.resolve({});
  },
  updatePreferences: (patch: unknown) => {
    calls.push({ update: patch });
    return Promise.resolve({});
  },
}));
vi.mock('@/lib/preferencesChannel', () => ({ announcePreferencesChanged: () => calls.push('announce') }));

import { InlinePreviewCard } from '@/pages/ChatAgent/components/charts/InlinePreviewCard';
import { PreviewCrumbs } from '@/pages/ChatAgent/components/filePanel/PreviewCrumbs';
import { useFileComments, type FileComments } from '@/pages/ChatAgent/components/filePanel/useFileComments';
import { WorkspaceProvider } from '@/pages/ChatAgent/contexts/WorkspaceContext';
import { useClearPreferences } from '@/hooks/useUpdatePreferences';

const WS = '11111111-2222-4333-8444-555555555555';
const PIN = i18n.t('customDashboard:setAsDashboard');

function wrap(node: ReactNode) {
  return (
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter>
        <WorkspaceProvider workspaceId={WS} downloadFile={null}>{node}</WorkspaceProvider>
      </MemoryRouter>
    </QueryClientProvider>
  );
}

describe('what a page or an app offers with no pack', () => {
  it('leaves a framed page its bot and comment tools alone', () => {
    let held: FileComments | null = null;
    function Harness() {
      held = useFileComments({
        workspaceId: WS, tabId: 'tab-1', file: 'reports/q3.html', commentViewer: 'html', source: false, active: true,
        readAt: null, ui: new Proxy({}, { get: () => () => null }) as never, threadId: 't1', dismissSelection: () => {},
      });
      return null;
    }
    render(wrap(<Harness />));
    const tools = (held as FileComments | null)?.tools;
    const children = isValidElement<{ children: ReactNode }>(tools) ? [tools.props.children].flat(2) : [];
    const names = children.filter(isValidElement).map((el) => (el.type as { name?: string }).name);
    expect(names).toEqual(['FileBotChip', 'CommentTools']);
  });

  it("draws an app's crumb row with no pin", () => {
    const entry = { port: 3000, title: 'App', path: '/x.html', loading: false } as never;
    render(wrap(<PreviewCrumbs entry={entry} onRefresh={() => {}} workspaceId={WS} threadId="t1" />));
    expect(screen.getByLabelText(i18n.t('filePanel:copyPrivateLink'))).toBeInTheDocument();
    expect(screen.queryByLabelText(PIN)).toBeNull();
  });

  it("draws an app card's menu with no pin", async () => {
    const artifact = { type: 'preview_url', port: 3000, title: 'App', path: '/x.html' };
    const { container } = render(wrap(createElement(InlinePreviewCard, { artifact, onClick: () => {} })));
    const trigger = container.querySelector('.turn-file-more') as HTMLElement;
    trigger.focus();
    fireEvent.keyDown(trigger, { key: 'Enter' });
    const items = await screen.findAllByRole('menuitem');
    expect(items.map((item) => item.textContent)).toEqual([
      i18n.t('chatView:chat.turnFiles.open'), i18n.t('filePanel:openInBrowser'), i18n.t('filePanel:copyPrivateLink'),
    ]);
  });
});

describe('a preference reset with no pack', () => {
  it('saves back only the look', async () => {
    let reset: (() => Promise<unknown>) | null = null;
    function Harness() {
      const { mutateAsync } = useClearPreferences();
      reset = () => mutateAsync();
      return null;
    }
    render(wrap(<Harness />));
    await act(async () => {
      await (reset as unknown as () => Promise<unknown>)();
    });
    expect(calls).toEqual(['clear', { update: { other_preference: { theme: 'dark' } } }, 'announce']);
  });
});
