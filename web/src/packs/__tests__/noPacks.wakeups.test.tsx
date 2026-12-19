import { describe, it, expect, vi } from 'vitest';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import type { TFunction } from 'i18next';

/**
 * A build that carries no pack, reading wakeups of a kind a pack adds on the
 * server: a listed one and a notice draw as neutral wakeups by their label,
 * else their kind's name, with no line of the pack's and no window, and a
 * notice of a kind nothing claims is kept rather than dropped.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatView', () => ({ default: [] }));
vi.mock('virtual:packs/chatStatus', () => ({ default: [] }));
vi.mock('virtual:packs/chatStream', () => ({ default: [] }));
vi.mock('virtual:packs/wakeups', () => ({ default: [] }));

import { chipFace, type FaceContext } from '@/pages/ChatAgent/components/chatView/trayFaces';
import { WakeupRow } from '@/pages/ChatAgent/components/messageList/WakeupRow';
import { WakeupListRows } from '@/pages/ChatAgent/components/wakeups/WakeupList';
import { nextWakeupLapse, triggerLabel, wakeupsAt, wakeupsReread } from '@/pages/ChatAgent/components/wakeupLabels';
import { coerceWakeNotice, deliveredNoticeRow, wakeTurnOpener } from '@/pages/ChatAgent/session/wakeupEvents';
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

// Past its window and with a level the pack would read, neither of which base knows.
function priceWakeup(over: Partial<Wakeup> = {}): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed', timezone: null,
    cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2030-01-01T14:00:00Z', fired_at: null,
    price: { symbol: 'ACME', kind: 'above', value: 205, pct_from: 'previous_close', armed_price: 190, fired_price: null, last: 198, level: 205 },
    order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

const RAW_PRICE = {
  wakeup_id: 'w-2', short_id: 'w_3f2a', kind: 'price', fired_at: '2030-01-01T14:05:00Z',
  price: { symbol: 'ACME', kind: 'above', value: 205, fired_price: 205.12 },
};

describe('a listed wakeup of a pack kind, with no pack', () => {
  it('reads by its kind name, never lapses, and asks no faster re-read', () => {
    const w = priceWakeup();
    expect(triggerLabel(w, t, 'en-US', NOW, 'UTC')).toBe('price');
    expect(wakeupsAt([w], NOW)[0]).toBe(w);
    expect(nextWakeupLapse([w], NOW - 7_200_000)).toBeNull();
    expect(wakeupsReread([w])).toBe(false);
  });

  it('draws in the list by its label, else its kind, with no line under its state', () => {
    const { container } = render(wrap(
      <ul>
        <WakeupListRows threadId={THREAD} wakeups={[priceWakeup(), priceWakeup({ wakeup_id: 'w-3', label: 'ACME breakout' })]} now={NOW} userTimezone="UTC" />
      </ul>,
    ));
    const rows = [...container.querySelectorAll('li[data-wakeup-state]')];
    expect(rows.map((row) => row.getAttribute('data-wakeup-state'))).toEqual(['armed', 'armed']);
    expect(rows[0].firstElementChild!.firstElementChild!.textContent).toBe('price');
    expect(rows[1].textContent).toContain('ACME breakout');
    expect(rows[1].textContent).toContain('price');
    expect(container.textContent).not.toContain('ACME ≥');
    expect(container.textContent).not.toContain('to go');
    expect(container.querySelector('[aria-hidden="true"].rounded-full')).toBeNull();
  });

  it("adds nothing to the tray's chip but its count", () => {
    const ctx: FaceContext = { t, locale: 'en-US', now: NOW, readings: {} };
    const face = chipFace('wakeups', { items: [priceWakeup()], userTimezone: 'UTC' }, 'full', ctx);
    expect(face.name).toBe(t('chatView:chat.wakeups.chip_one_untimed'));
  });
});

describe('a wake notice of a pack kind, with no pack', () => {
  it('is kept without the fields only the pack reads, and draws neutrally', () => {
    const notice = coerceWakeNotice(RAW_PRICE);
    expect(notice).toMatchObject({ wakeup_id: 'w-2', kind: 'price' });
    expect(notice).not.toHaveProperty('price');
    const arrival: WakeupArrival = { source: 'delivered', notices: [notice!] };
    const row = render(wrap(<WakeupRow wakeup={arrival} />)).container.firstElementChild!;
    expect(row).toHaveAttribute('data-wakeup', 'delivered');
    expect(row).not.toHaveAttribute('data-market-alert');
    expect(row.textContent).toBe('Wakeup: price');
  });

  it('keeps a notice of a kind nothing claims, and draws it by its label, else its name', () => {
    const labelled = coerceWakeNotice({ wakeup_id: 'z1', kind: 'zz_probe', label: 'The probe' });
    const bare = coerceWakeNotice({ wakeup_id: 'z2', kind: 'zz_probe' });
    expect(labelled).toMatchObject({ kind: 'zz_probe', label: 'The probe' });
    const wake: WakeupArrival = { source: 'wake', notices: [labelled!, bare!], turnIndex: 1 };
    expect(render(wrap(<WakeupRow wakeup={wake} />)).container.textContent).toBe('Woke the agent: The probe and zz_probe');
    const delivered = deliveredNoticeRow({ content: '', wakeup: { wakeup_id: 'z3', kind: 'zz_probe' } } as never, new Date(NOW));
    expect(delivered?.wakeup?.notices.map((n) => n.kind)).toEqual(['zz_probe']);
  });

  it('reads no target set before wakeups, which only a pack knows', () => {
    expect(deliveredNoticeRow({ content: '', market_alert: { target_id: 't1', symbol: 'ACME' } } as never, new Date(NOW))).toBeNull();
    const opener = wakeTurnOpener(3, { market_target: { target_id: 't1', symbol: 'ACME' } }, new Date(NOW));
    expect(opener?.wakeup).toEqual({ source: 'wake', notices: [], turnIndex: 3, legacy: true });
  });
});
