import { describe, it, expect, vi } from 'vitest';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import type { TFunction } from 'i18next';

/**
 * A pack that adds a kind of wakeup the server sends, through its slots
 * alone: base draws its transcript row, its list row with the line it adds,
 * its chip note and its window, and keeps the fields it reads off a notice,
 * with no edit to base.
 */

const probe = vi.hoisted(() => {
  type Fields = { gauge?: number | null };
  const gauge = (w: unknown) => (w as Fields).gauge ?? null;
  return {
    wakeups: {
      kinds: {
        zz_probe: {
          trigger: (w: unknown) => `probe at ${gauge(w)}`,
          label: (w: unknown) => `probe watching ${gauge(w)}`,
          lapsesAs: 'expired' as const,
          firedDetail: (w: unknown) => `read ${gauge(w)}`,
          rereads: () => true,
          chipNote: (w: unknown) => ({ text: `probe ${gauge(w)} left`, short: `${gauge(w)}`, distance: gauge(w) ?? Infinity }),
          listLine: (w: unknown) => ({ text: `probe line ${gauge(w)}`, progress: 0.25 }),
        },
      },
      noticeFields: (raw: Readonly<Record<string, unknown>>) => ({ gauge: typeof raw.gauge === 'number' ? raw.gauge : null }),
    },
    chat: {
      wakeups: {
        zz_probe: {
          trigger: () => 'the probe tripped',
          clause: (notice: unknown) => `the probe read ${gauge(notice)}`,
          woke: (label: string) => `Probe woke the agent: ${label}`,
        },
      },
    },
  };
});

vi.mock('virtual:packs/wakeups', () => ({ default: [{ pack: 'probe', part: probe.wakeups }] }));
vi.mock('virtual:packs/chat', () => ({ default: [{ pack: 'probe', part: probe.chat }] }));
vi.mock('virtual:packs/chatView', () => ({ default: [] }));
vi.mock('virtual:packs/chatStatus', () => ({ default: [] }));
vi.mock('virtual:packs/chatStream', () => ({ default: [] }));

import { chipFace, type FaceContext } from '@/pages/ChatAgent/components/chatView/trayFaces';
import { WakeupRow } from '@/pages/ChatAgent/components/messageList/WakeupRow';
import { WakeupListRows } from '@/pages/ChatAgent/components/wakeups/WakeupList';
import { stateLabel, wakeupsAt, wakeupsReread } from '@/pages/ChatAgent/components/wakeupLabels';
import { coerceWakeNotice } from '@/pages/ChatAgent/session/wakeupEvents';
import i18n from '@/i18n';
import type { WakeupArrival } from '@/types/chat';
import type { Wakeup } from '@/types/wakeups';

const THREAD = '7d1c2a4e-0b3f-4c55-9a61-2f8e5d9b0c17';
const NOW = Date.parse('2030-01-01T15:00:00Z');
const t = i18n.t.bind(i18n) as unknown as TFunction;

function wrap(children: ReactNode) {
  return (
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>{children}</MemoryRouter>
    </QueryClientProvider>
  );
}

function probeWakeup(over: Partial<Wakeup> & { gauge?: number } = {}): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'zz_probe', state: 'armed', timezone: null,
    cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2030-01-01T17:00:00Z', fired_at: null,
    cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z', gauge: 3,
    ...over,
  } as Wakeup;
}

describe("a pack's own kind of wakeup", () => {
  it("keeps the fields the pack reads off a notice, and draws the transcript row in the pack's words", () => {
    const notice = coerceWakeNotice({ wakeup_id: 'z1', kind: 'zz_probe', gauge: 7 });
    expect(notice).toMatchObject({ kind: 'zz_probe', gauge: 7 });
    const delivered: WakeupArrival = { source: 'delivered', notices: [notice!] };
    expect(render(wrap(<WakeupRow wakeup={delivered} />)).container.textContent).toBe('Wakeup: the probe read 7');
    const wake: WakeupArrival = { source: 'wake', notices: [notice!], turnIndex: 1 };
    expect(render(wrap(<WakeupRow wakeup={wake} />)).container.textContent).toBe('Probe woke the agent: the probe read 7');
  });

  it("draws its list row with the pack's title and line, and its window", () => {
    const { container } = render(wrap(
      <ul><WakeupListRows threadId={THREAD} wakeups={[probeWakeup()]} now={NOW} userTimezone="UTC" /></ul>,
    ));
    const text = container.textContent ?? '';
    expect(text).toContain('probe watching 3');
    expect(text).toContain('probe line 3');
    expect(text).toContain(stateLabel(probeWakeup(), t, 'en-US', NOW, 'UTC'));
    expect(stateLabel(probeWakeup(), t, 'en-US', NOW, 'UTC')).toBe(t('chatView:chat.wakeups.stateLapses', { when: 'in 2h' }));
    expect(container.querySelector('[style*="width: 25%"]')).not.toBeNull();
  });

  it('lapses as the pack says, reads its fired detail, and asks the listing to re-read', () => {
    const lapsed = wakeupsAt([probeWakeup({ expires_at: '2030-01-01T14:00:00Z' })], NOW)[0];
    expect(lapsed).toMatchObject({ state: 'expired', cancellable: false });
    const fired = probeWakeup({ state: 'fired', fired_at: '2030-01-01T14:05:00Z', gauge: 9 });
    expect(stateLabel(fired, t, 'en-US', NOW, 'UTC')).toMatch(/· read 9$/);
    expect(wakeupsReread([probeWakeup()])).toBe(true);
  });

  it("puts the nearest one's note on the tray's chip", () => {
    const ctx: FaceContext = { t, locale: 'en-US', now: NOW, readings: {} };
    const items = [probeWakeup({ wakeup_id: 'a', gauge: 5 }), probeWakeup({ wakeup_id: 'b', gauge: 2 })];
    const full = chipFace('wakeups', { items, userTimezone: 'UTC' }, 'full', ctx);
    expect(full.name).toBe(`${t('chatView:chat.wakeups.chip_other_untimed', { count: 2 })} · probe 2 left`);
    const tight = render(<>{chipFace('wakeups', { items, userTimezone: 'UTC' }, 'tight', ctx).content}</>);
    expect(tight.container.textContent).toBe('2');
  });
});
