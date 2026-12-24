/**
 * The market watch's chip face, and the thread's quotes as the tray's other
 * faces read them.
 */
import { describe, it, expect } from 'vitest';
import { render, within } from '@testing-library/react';
import i18n from '@/i18n';
import type { Wakeup } from '@/types/wakeups';
import { chipFace, useFaceContext, type ChipFace, type FaceContext } from '@/pages/ChatAgent/components/chatView/trayFaces';
import { FixedThreadQuotes } from '../threadQuotes';
import { lastTrade, type ThreadQuote } from '../threadQuotesContext';

// Neutral placeholder tickers and made-up prices only.
function quote(price: number, pct: number): ThreadQuote {
  return { price, pct, ext: null, places: 2, currency: 'USD', line: [], live: true };
}

const ctx = (quotes: Record<string, ThreadQuote> = {}): FaceContext => ({
  t: i18n.t.bind(i18n),
  locale: 'en-US',
  now: Date.parse('2030-01-01T12:00:00Z'),
  readings: { wakeupPrice: (symbol) => lastTrade(quotes[symbol]), quotes },
});

function drawn(face: ChipFace): HTMLElement {
  return render(<span className={face.className} title={face.title}>{face.content}</span>).container.firstElementChild as HTMLElement;
}

function shown(face: ChipFace): string {
  return drawn(face).textContent ?? '';
}

function priceWakeup(over: Partial<Wakeup> = {}): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2099-01-02T00:00:00Z', fired_at: null,
    price: { symbol: 'AMD', kind: 'above', value: 471.6, pct_from: null, armed_price: null, fired_price: null, last: 400, level: 471.6 },
    order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

describe('the thread\'s readings', () => {
  it('read a price wakeup\'s distance at the after-hours print, not the close in the headline', () => {
    const extended: ThreadQuote = { ...quote(100, 1), ext: { label: 'AH', price: 108, change: 8, pct: 8 } };
    const target = { items: [priceWakeup({ price: { ...priceWakeup().price!, level: 110, value: 110 } })], userTimezone: null };
    let read: FaceContext | null = null;
    function Probe() {
      read = useFaceContext();
      return null;
    }
    render(<FixedThreadQuotes quotes={{ bySymbol: { AMD: extended }, phase: 'open' }}><Probe /></FixedThreadQuotes>);
    expect(shown(chipFace('wakeups', target, 'compact', read!))).toBe('AMD 1.9% away');
  });
});

describe('the watch face', () => {
  it('prices each ticker in full and draws only directions when tight', () => {
    const watch = { symbols: ['NVDA', 'AMD'] };
    const quotes = { NVDA: quote(125.53, -14.01), AMD: quote(400, 2.5) };
    expect(shown(chipFace('watch', watch, 'full', ctx(quotes)))).toContain('NVDA$125.53-14.01%·AMD$400.00+2.50%');
    const tight = chipFace('watch', watch, 'tight', ctx(quotes));
    expect(shown(tight)).not.toContain('%');
    expect(tight.title).toContain('NVDA $125.53 -14.01% · AMD $400.00 +2.50%');
    expect(tight.name).toBe('Open live market watch');
  });

  it('keeps the symbol and a place of the move when compact, the full line in its title', () => {
    const quotes = { NVDA: quote(125.53, -14.01), AMD: quote(400, -13.25) };
    const compact = chipFace('watch', { symbols: ['NVDA', 'AMD'] }, 'compact', ctx(quotes));
    const chip = drawn(compact);
    expect(chip).toHaveTextContent('NVDA-14.0%AMD-13.3%');
    expect(chip).not.toHaveTextContent('$');
    expect(compact.title).toContain('NVDA $125.53 -14.01% · AMD $400.00 -13.25%');
    expect(within(chip).getByText('Watching NVDA, AMD')).toHaveClass('sr-only');
  });

  it('draws each move as an arrow when tight, a flat one as a dot, read the same as in full', () => {
    const quotes = { NVDA: quote(125.53, -14.01), AMD: quote(400, 2.5), TSM: quote(180, 0.01) };
    const chip = drawn(chipFace('watch', { symbols: ['NVDA', 'AMD', 'TSM'] }, 'tight', ctx(quotes)));
    expect(chip).toHaveTextContent(/^Watching NVDA, AMD, TSMNVDAAMDTSM·$/);
    expect(chip.querySelectorAll('svg path')).toHaveLength(2);
    expect(within(chip).getByText('Watching NVDA, AMD, TSM')).toHaveClass('sr-only');
  });

  it('marks the first three tickers when tight and counts the rest', () => {
    const watch = { symbols: ['NVDA', 'AMD', 'TSM', 'AVGO', 'QCOM'] };
    expect(shown(chipFace('watch', watch, 'tight', ctx()))).toMatch(/NVDAAMDTSM\+2$/);
  });

  it('names more tickers than it prices, as a live region truncated when short of room', () => {
    const quotes = { NVDA: quote(125.53, -14.01), AMD: quote(400, -13.25) };
    const chip = drawn(chipFace('watch', { symbols: ['NVDA', 'AMD', 'TSLA'] }, 'compact', ctx(quotes)));
    const label = within(chip).getByText('Watching NVDA, AMD, TSLA');
    expect(label).toHaveClass('truncate');
    expect(label).toHaveAttribute('role', 'status');
  });
});

