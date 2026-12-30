import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';

// i18n passthrough — assert on raw keys / publisher strings, not translations.
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (k: string) => k }),
}));

type Exporter = { full: () => { text: string; data: { items: { publishedAt?: string }[] } } };
let exporter: Exporter | undefined;
vi.mock('@/lib/chatContext/contextSnapshot', () => ({
  useWidgetContextExport: (_id: string, exp: Exporter) => {
    exporter = exp;
  },
}));
// Peripheral widget plumbing the test doesn't exercise.
vi.mock('@/pages/Dashboard/components/RowAttachButton', () => ({
  RowAttachButton: () => null,
}));

const openNews = vi.fn();
vi.mock('@/pages/Dashboard/widgets/framework/DashboardDataContext', () => ({
  useDashboardContext: () => ({
    portfolio: { rows: [], loaded: true },
    watchlist: { rows: [], loaded: true },
    modals: { openNews },
  }),
}));
vi.mock('@/pages/Dashboard/hooks/useTickerNews', () => ({
  useListNews: () => listNews,
}));
vi.mock('@/pages/Dashboard/hooks/useDashboardData', () => ({
  useDashboardNews: () => feeds,
}));

import '../../index'; // populate widget registry
import { getWidget } from '../../framework/WidgetRegistry';

function makeItem(id: string, title: string, source: string, publishedAt: string | null = null) {
  return { id, title, source, publishedAt, tickers: [], favicon: null, image: null, isHot: false, articleUrl: 'https://x' };
}

function baseFeeds() {
  return {
    top: { items: [makeItem('c1', 'Curated headline one', 'Bloomberg'), makeItem('c2', 'Curated headline two', 'Reuters')], loading: false, isFetchingNextPage: false },
    market: { items: [makeItem('m1', 'Market headline', 'CNBC')], loading: false, isFetchingNextPage: false },
  };
}

let feeds: ReturnType<typeof baseFeeds>;
let listNews: { items: unknown[]; loading: boolean; failed: boolean; noSymbols: boolean };

function renderWidget(config: { source?: string }) {
  const def = getWidget('news.feed');
  if (!def) throw new Error('news.feed not registered');
  const Component = def.component;
  return render(
    <Component instance={{ id: 'nf-1', type: 'news.feed', config }} updateConfig={vi.fn()} />,
  );
}

describe('NewsFeedWidget', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    feeds = baseFeeds();
    listNews = { items: [], loading: false, failed: false, noSymbols: true };
  });

  it.each([
    ['no symbols', { noSymbols: true }, 'emptyAddTo'],
    ['symbols without a story', { noSymbols: false }, 'emptyList'],
    ['a feed that could not be read', { noSymbols: false, failed: true }, 'emptyFailed'],
  ])('an empty watchlist tab says why: %s', (_case, state, key) => {
    listNews = { ...listNews, ...state };
    renderWidget({ source: 'watchlist' });
    expect(screen.getByText(`dashboard:widgets.newsFeed.${key}`)).toBeInTheDocument();
  });

  it('Top tab renders TickerTick curated items', () => {
    renderWidget({ source: 'top' });
    expect(screen.getByText('Curated headline one')).toBeInTheDocument();
    expect(screen.getByText('Curated headline two')).toBeInTheDocument();
  });

  it('by-source dropdown filters the active feed to a publisher', () => {
    renderWidget({ source: 'top' });

    const select = screen.getByRole('combobox') as HTMLSelectElement;
    // Facet derives from loaded items: All + Bloomberg + Reuters.
    const optionValues = within(select).getAllByRole('option').map((o) => (o as HTMLOptionElement).value);
    expect(optionValues).toEqual(['all', 'Bloomberg', 'Reuters']);

    fireEvent.change(select, { target: { value: 'Reuters' } });
    expect(screen.queryByText('Curated headline one')).not.toBeInTheDocument();
    expect(screen.getByText('Curated headline two')).toBeInTheDocument();
  });

  it('time filter buckets on the ISO publishedAt, not the "10m ago" display string', () => {
    const now = Date.now();
    const recent = {
      id: 'r1', title: 'Recent story', source: 'Bloomberg',
      publishedAt: new Date(now - 10 * 60 * 1000).toISOString(),
      tickers: [], favicon: null, image: null, isHot: false, articleUrl: 'https://x',
    };
    const old = {
      id: 'o1', title: 'Old story', source: 'Bloomberg',
      publishedAt: new Date(now - 3 * 86400 * 1000).toISOString(),
      tickers: [], favicon: null, image: null, isHot: false, articleUrl: 'https://x',
    };
    feeds.top.items = [recent, old];
    renderWidget({ source: 'top' });

    // Both visible under ALL.
    expect(screen.getByText('Recent story')).toBeInTheDocument();
    expect(screen.getByText('Old story')).toBeInTheDocument();

    fireEvent.click(screen.getByText('dashboard:widgets.newsFeed.range_1h'));
    expect(screen.getByText('Recent story')).toBeInTheDocument();
    expect(screen.queryByText('Old story')).not.toBeInTheDocument();
  });

  it('hands the agent the publish timestamp, not the reader\'s "5m ago"', () => {
    const publishedAt = '2026-09-30T13:55:00.000Z';
    feeds.market.items[0].publishedAt = publishedAt;
    renderWidget({ source: 'market' });

    const snapshot = exporter!.full();
    expect(snapshot.data.items[0].publishedAt).toBe(publishedAt);
    expect(snapshot.text).toContain(`| CNBC | ${publishedAt} |`);
  });

  it('Market tab reads its own paging state (spinner while fetching next page)', () => {
    feeds.market.isFetchingNextPage = true;
    renderWidget({ source: 'market' });
    expect(screen.getByRole('status')).toBeInTheDocument();
  });

  it('portfolio tab never pages (no spinner even with paging flags set)', () => {
    feeds.top.isFetchingNextPage = true;
    feeds.market.isFetchingNextPage = true;
    renderWidget({ source: 'portfolio' });
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('exposes "top" in the Zod source enum and the default config round-trips', () => {
    const def = getWidget('news.feed')!;
    expect(def.configSchema!.safeParse({ source: 'top', limit: 50 }).success).toBe(true);
    expect(def.configSchema!.safeParse(def.defaultConfig).success).toBe(true);
  });
});
