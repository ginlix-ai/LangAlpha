import { describe, it, expect, vi } from 'vitest';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';

/**
 * A build that carries no pack: the Status panel draws its own sections and
 * no market watch, a price wakeup's row reads as a neutral wakeup by its own
 * label, and the tray draws its base chips, leaving the watch out.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatView', () => ({ default: [] }));
vi.mock('virtual:packs/chatStatus', () => ({ default: [] }));

import StatusPanel from '@/pages/ChatAgent/components/StatusPanel';
import { ComposerTrayStrip } from '@/pages/ChatAgent/components/chatView/ComposerTray';
import { ThreadStatusContext, threadWork, type ThreadStatus } from '@/pages/ChatAgent/components/chatView/threadStatus';
import { trayContentsOf, type TrayContents } from '@/pages/ChatAgent/components/chatView/useTrayContents';
import { WakeupRow } from '@/pages/ChatAgent/components/messageList/WakeupRow';
import { noticeName } from '@/pages/ChatAgent/components/messageList/wakeupRowLabels';
import i18n from '@/i18n';
import type { PlanStep, WakeupArrival } from '@/types/chat';
import type { WakeNotice, Wakeup } from '@/types/wakeups';

const THREAD = '7d1c2a4e-0b3f-4c55-9a61-2f8e5d9b0c17';
const PLAN: PlanStep[] = [{ title: 'Compare margins', status: 'in_progress' }];

function wrap(children: ReactNode) {
  return (
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>{children}</MemoryRouter>
    </QueryClientProvider>
  );
}

function statusOf(contents: Partial<TrayContents>, allWakeups: Wakeup[] | null = null): ThreadStatus {
  const full: TrayContents = {
    plan: null, watch: null, wakeups: null, commands: null, tasks: null, analysts: null, reportBack: null, linked: null, ...contents,
  };
  return {
    contents: trayContentsOf(full, full.plan),
    work: threadWork(full, false),
    latestPlan: null,
    allWakeups: allWakeups && { items: allWakeups, userTimezone: null },
    focus: null,
    from: null,
    threadId: THREAD,
    onOpenTask: () => {},
    onOpenCommand: () => {},
    onJumpToLatest: () => {},
    onOpenStatus: () => {},
  };
}

function timedWakeup(): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_5d1e', label: null, kind: 'at', state: 'armed', timezone: 'UTC',
    cron: null, at: '2099-01-02T14:30:00Z', until: null, next_fire_at: '2099-01-02T14:30:00Z',
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: null, fired_at: null,
    price: null, order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
  };
}

const PRICE_NOTICE: WakeNotice = {
  wakeup_id: 'w-2', short_id: 'w_3f2a', label: null, kind: 'price', notice: 'fire', seq: 1, total: 1, last: true,
  skipped: 0, fired_at: '2030-01-01T15:05:00Z',
  price: { symbol: 'ACME', kind: 'above', value: 205, pct_from: null, armed_price: null, fired_price: 205.12 },
};

describe('the Status panel with no pack', () => {
  it('draws no market watch, even for a watch the session still holds', () => {
    const { container } = render(wrap(
      <ThreadStatusContext value={statusOf({ watch: { symbols: ['ACME'] } })}><StatusPanel /></ThreadStatusContext>,
    ));
    expect(container.querySelector('[data-status-section]')).toBeNull();
    expect(container.textContent).not.toContain('ACME');
  });

  it('keeps its own sections in their order, the empty wakeups saying so', () => {
    const { container, rerender } = render(wrap(
      <ThreadStatusContext value={statusOf({}, [])}><StatusPanel /></ThreadStatusContext>,
    ));
    const sections = () => [...container.querySelectorAll('[data-status-section]')].map((el) => el.getAttribute('data-status-section'));
    expect(sections()).toEqual(['wakeups']);
    expect(container.textContent).toContain(i18n.t('chatView:chat.wakeups.panelEmpty'));
    rerender(wrap(
      <ThreadStatusContext value={{ ...statusOf({ wakeups: { items: [timedWakeup()], userTimezone: null } }, [timedWakeup()]), latestPlan: { steps: PLAN, state: 'live' } }}>
        <StatusPanel />
      </ThreadStatusContext>,
    ));
    expect(sections()).toEqual(['plan', 'wakeups']);
  });
});

describe('a wakeup row with no pack', () => {
  it('draws a price wakeup as a neutral wakeup, by its label', () => {
    const arrival: WakeupArrival = { source: 'delivered', notices: [{ ...PRICE_NOTICE, label: 'ACME breakout' }] };
    const { container } = render(wrap(<WakeupRow wakeup={arrival} />));
    const row = container.firstElementChild!;
    expect(row).toHaveAttribute('data-wakeup', 'delivered');
    expect(row).not.toHaveAttribute('data-market-alert');
    expect(row.querySelector('img')).toBeNull();
    expect(row.textContent).toBe('Wakeup: ACME breakout');
  });

  it('names an unlabelled one by its kind, and a legacy alert as no wakeup in particular', () => {
    const t = i18n.t.bind(i18n);
    expect(noticeName(PRICE_NOTICE, t, 'en-US', Date.now(), 'UTC')).toBe('price');
    const wake: WakeupArrival = { source: 'wake', notices: [PRICE_NOTICE], turnIndex: 1 };
    expect(render(wrap(<WakeupRow wakeup={wake} />)).container.textContent).toBe('Woke the agent: price');
    const legacy: WakeupArrival = { source: 'delivered', notices: [], legacy: true };
    expect(render(wrap(<WakeupRow wakeup={legacy} />)).container.textContent).toBe(t('toolArtifact:tool.scheduleWakeup'));
  });
});

describe('the tray with no pack', () => {
  it('draws its own chips and leaves out the watch nothing draws', () => {
    const status = statusOf({ plan: PLAN, watch: { symbols: ['ACME'] }, wakeups: { items: [timedWakeup()], userTimezone: null } });
    const { container } = render(wrap(<ThreadStatusContext value={status}><ComposerTrayStrip /></ThreadStatusContext>));
    const probe = [...container.querySelectorAll('[data-level="full"] [data-chip]')].map((el) => el.getAttribute('data-chip'));
    expect(probe).toEqual(['plan', 'wakeups', 'status']);
    expect(container.textContent).not.toContain('ACME');
    expect(container.textContent).toContain('Compare margins');
  });
});
