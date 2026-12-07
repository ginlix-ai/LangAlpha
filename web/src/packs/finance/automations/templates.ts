import { BarChart3, CalendarSearch, Sun, TrendingUp } from 'lucide-react';
import { US_MARKET_TZ } from '@/lib/bars/exchanges';
import type { PackTemplate } from '@/packs/slots/automationForms';

/** In this order before the blank start among the starting points:
 *  recurring first, then the triggered and one-time kinds, so like cadences
 *  read side by side. The menu leads with the price alert. */
const LAST = 'end';
const BEFORE_BLANK = { before: 'custom' } as const;

/** A template tied to the US session (the pre-market briefing) keeps New
 *  York, since its hour is a market's. */
export const FINANCE_TEMPLATES: readonly PackTemplate[] = [
  {
    id: 'morning_briefing',
    nameKey: 'automation:templateMorningBriefing',
    descriptionKey: 'automation:templateMorningBriefingDesc',
    icon: Sun,
    runsIn: 'all',
    defaults: {
      trigger_type: 'cron',
      cron_expression: '0 7 * * 1-5',
      timezone: US_MARKET_TZ,
      instruction:
        'Provide a pre-market briefing covering: overnight market moves, key economic data releases today, notable earnings reports, and sector trends to watch.',
    },
    place: { menu: LAST, starters: BEFORE_BLANK },
    recurring: true,
  },
  {
    id: 'weekly_review',
    nameKey: 'automation:templateWeeklyReview',
    descriptionKey: 'automation:templateWeeklyReviewDesc',
    icon: BarChart3,
    runsIn: 'workspace',
    defaults: {
      trigger_type: 'cron',
      cron_expression: '0 22 * * 5',
      timezone: US_MARKET_TZ,
      instruction:
        "Analyze my portfolio's weekly performance. Create charts showing returns vs benchmarks, sector allocation, and risk metrics. Identify positions that need attention and suggest rebalancing actions.",
    },
    place: { menu: LAST, starters: BEFORE_BLANK },
    recurring: true,
  },
  {
    id: 'price_alert',
    nameKey: 'automation:templatePriceAlert',
    descriptionKey: 'automation:templatePriceAlertDesc',
    icon: TrendingUp,
    runsIn: 'all',
    defaults: {
      trigger_type: 'price',
      instruction:
        'Analyze recent news and market sentiment for {symbol} to explain the price movement. Include key catalysts, analyst reactions, and short-term outlook.',
    },
    place: { menu: { before: 'morning_briefing' }, starters: BEFORE_BLANK },
    recurring: true,
  },
  {
    id: 'earnings_watch',
    nameKey: 'automation:templateEarningsWatch',
    descriptionKey: 'automation:templateEarningsWatchDesc',
    icon: CalendarSearch,
    runsIn: 'workspace',
    defaults: {
      trigger_type: 'once',
      instruction:
        'Run a deep earnings analysis for {symbol}: review recent financial statements, analyst estimates, historical earnings surprises, options activity, and key metrics to watch. Create a comprehensive pre-earnings report.',
    },
    place: { menu: LAST, starters: BEFORE_BLANK },
  },
];
