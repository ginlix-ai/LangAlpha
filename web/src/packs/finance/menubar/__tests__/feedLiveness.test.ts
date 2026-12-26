// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { OVERDUE_MS, type QuoteRefresh } from '@/lib/quotes/overdue';
import { panelLiveness, rowLiveness, type LivenessRow } from '../feedLiveness';

const NOW = 1_800_000_000_000;

/** A quote last confirmed and last refused this long ago, in seconds. */
const refresh = (confirmed: number, refused: number | null = null, fetchStatus: QuoteRefresh['fetchStatus'] = 'idle'): QuoteRefresh => ({
  dataUpdatedAt: NOW - confirmed * 1000,
  errorUpdatedAt: refused === null ? 0 : NOW - refused * 1000,
  fetchStatus,
});

function row(over: Partial<LivenessRow> = {}): LivenessRow {
  return {
    key: 'AAPL',
    isIndex: false,
    fields: { tier: 'realtime', freshness: { label: 'live', measured: true, closed: false } },
    refresh: refresh(5),
    streaming: false,
    ...over,
  };
}

const lastClose = { tier: 'delayed_15m' as const, freshness: { label: 'live' as const, measured: true, closed: true } };
const stale = { tier: 'realtime' as const, freshness: { label: 'stale' as const, measured: true, closed: false } };

describe('panelLiveness', () => {
  it('reads Live while the socket streams, over an index at its last close', () => {
    const state = panelLiveness([row({ key: 'GSPC', isIndex: true, fields: lastClose }), row({ streaming: true })], NOW);
    expect(state).toMatchObject({ dot: 'live', row: { kind: 'streaming' } });
  });

  it('reads a polled current quote as realtime, and only indices at their close as last close', () => {
    expect(panelLiveness([row()], NOW)?.dot).toBe('realtime');
    expect(panelLiveness([row({ isIndex: true, fields: lastClose })], NOW)).toMatchObject({
      dot: 'closed',
      row: { spec: { key: 'marketView:header.statusLastClose' } },
    });
  });

  it('lets one stale row name the whole panel', () => {
    const state = panelLiveness([row({ streaming: true }), row({ key: 'MSFT', fields: stale })], NOW);
    expect(state).toMatchObject({ dot: 'warning', row: { spec: { key: 'marketView:header.statusStale' } } });
  });

  it('calls a figure not refreshed past the limit overdue, ahead of a stale label', () => {
    const overdue = row({ key: 'GSPC', isIndex: true, fields: lastClose, refresh: refresh(OVERDUE_MS / 1000 + 1) });
    expect(panelLiveness([row({ fields: stale }), overdue], NOW)?.row.kind).toBe('overdue');
    // A read in flight is not overdue: the panel just opened and asked again.
    expect(rowLiveness({ ...overdue, refresh: refresh(600, null, 'fetching') }, NOW)?.kind).toBe('freshness');
    // An overdue row is overdue even while the socket streams it: no tick has reached it either.
    expect(rowLiveness({ ...overdue, streaming: true }, NOW)?.kind).toBe('overdue');
  });

  it('keeps a figure overdue through each retry, but gives a read made after a pause its time', () => {
    const kind = (confirmed: number, refused: number) =>
      rowLiveness(row({ refresh: refresh(confirmed, refused, 'fetching') }), NOW)?.kind;
    // Polls failed at 60 s and 120 s; the one at 180 s is out.
    expect(kind(180, 60)).toBe('overdue');
    // One failed, then the panel was shut for ten minutes.
    expect(kind(700, 640)).toBe('freshness');
    // It was overdue before the panel was shut.
    expect(kind(1000, 640)).toBe('overdue');
  });

  it('says nothing for rows that carry no freshness', () => {
    expect(panelLiveness([row({ fields: { tier: null, freshness: null } })], NOW)).toBeNull();
    expect(panelLiveness([], NOW)).toBeNull();
  });
});
