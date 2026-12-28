import { cached, read, stream } from '@/lib/appBridge/entries';
import type { BridgePart } from '@/packs/slots/bridge';
import { QuotePump } from '../appBridge/QuotePump';
import {
  parseBrief,
  parseEarnings,
  parseNews,
  parseQuotes,
  readBars,
  readBarsBatch,
  readBrief,
  readEarnings,
  readHoldings,
  readNews,
  readProfiles,
  readQuoteArgs,
  readQuotes,
  readWatchlists,
} from '../appBridge/methods';

const noArgs = (): null => null;

/** A stream follows a watchlist's worth of names; a read, a screen's. */
const STREAM_MAX_SYMBOLS = 200;

/**
 * Finance's methods, the scope that gates each, and whether a `req` or a
 * `sub` calls it. The kit names these too (pinned by
 * `tests/unit/plugins/test_dashboard_kit_protocol.py`, which reads this table).
 */
const bridge: BridgePart = {
  methods: {
    'quotes.get': read('quotes', readQuotes),
    'bars.get': read('quotes', readBars),
    'bars.batch': read('quotes', readBarsBatch),
    'profiles.get': read('quotes', readProfiles),
    'quotes.stream': stream({
      scope: 'quotes',
      parse: (params) => parseQuotes(params, STREAM_MAX_SYMBOLS),
      first: (args, queryClient) => readQuoteArgs(args, queryClient),
      Pump: QuotePump,
    }),
    'watchlists.list': read('watchlists', cached('watchlists.list', 60_000, noArgs, readWatchlists)),
    'news.list': read('news', cached('news.list', 120_000, parseNews, readNews)),
    'brief.today': read('brief', cached('brief.today', 300_000, parseBrief, readBrief)),
    'earnings.calendar': read('earnings', cached('earnings.calendar', 600_000, parseEarnings, readEarnings)),
    'portfolio.holdings': read('portfolio', cached('portfolio.holdings', 60_000, noArgs, readHoldings)),
  },
};

export default bridge;
