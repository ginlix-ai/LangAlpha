// What finance's methods answer with (`res.data`, and `evt.data` for
// `quotes.stream`), normalized here so the app side never sees a backend
// response and a backend change never reaches a built app.

/**
 * How current a quote or bar series is, in the words and color the app itself
 * shows it with, so a built page never words a delay differently from the
 * page around it.
 */
export interface Freshness {
  state: 'live' | 'delayed' | 'eod' | 'stale' | 'incomplete';
  /** The app's own words for the state, in the user's language ("Realtime", "Delayed 15 min", "Last close"). */
  label: string;
  /** The color it takes: FRESHNESS_TONE in web/src/lib/freshness.ts. */
  tone: 'live' | 'neutral' | 'warning';
  /** ISO time of the newest print or bar, when known. */
  asOf: string | null;
  /** The data provider's display name, when known. */
  source: string | null;
}

export interface Quote {
  symbol: string;
  name: string | null;
  price: number | null;
  change: number | null;
  changePercent: number | null;
  previousClose: number | null;
  open: number | null;
  high: number | null;
  low: number | null;
  volume: number | null;
  currency: string | null;
  /** Null when the row carries nothing that can be stated. */
  freshness: Freshness | null;
  /**
   * ISO time the price was last confirmed, once its refreshes have stopped
   * landing; `freshness` is then `stale`, which is what a kit from before this
   * field shows. Null while they land, which says nothing of the price itself:
   * a provider can answer with an old one, and `freshness` says so.
   */
  staleSince: string | null;
}

/** `time` is seconds on the market's wall clock, read as UTC: format it in UTC to show market time. */
export interface Bar { time: number; open: number; high: number; low: number; close: number; volume: number }

/** One symbol's answer to `bars.batch`: a symbol that failed carries `error` and no bars. */
export interface BarSeries { symbol: string; bars: Bar[]; freshness: Freshness | null; error: string | null }

export interface Profile {
  symbol: string;
  name: string | null;
  sector: string | null;
  industry: string | null;
  /** In `currency`. */
  marketCap: number | null;
  currency: string | null;
  exchange: string | null;
  country: string | null;
}

export interface Watchlist { id: string; name: string; items: { symbol: string; name: string | null }[] }

export interface NewsItem {
  id: string;
  title: string;
  url: string | null;
  source: string | null;
  publishedAt: string | null;
  tickers: string[];
  imageUrl: string | null;
}

export interface BriefItem { id: string; title: string; summary: string | null; createdAt: string | null }

export interface EarningsItem {
  symbol: string;
  date: string;
  time: string | null;
  epsEstimated: number | null;
  revenueEstimated: number | null;
}

export interface Holding {
  symbol: string;
  name: string | null;
  quantity: number;
  averageCost: number | null;
  currency: string | null;
  account: string | null;
}
