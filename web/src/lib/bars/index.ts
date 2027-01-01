/**
 * CMDP progressive bars protocol — frontend client, types, and currency-aware
 * price formatting. See ./marketProtocol for the wire contract.
 */
export type { ChartBar } from './marketProtocol';

export { fetchStockData } from './legacyBars';
export type { StockDataResult } from './legacyBars';

export {
  chartPriceFormat,
  currencyForSymbol,
  currencyMark,
  currencySymbol,
  fixedUpTo,
  formatMoney,
  formatPrice,
  quotePlaces,
  resolveCurrency,
  resolveDisplayCurrency,
} from './currencyDisplay';

export {
  US_MARKET_TZ,
  displaySpelling,
  isIndexFamilySpelling,
  isIndexListing,
  isUSEquity,
  quoteCurrency,
  timezoneForSymbol,
  venueLabelForSymbol,
} from './exchanges';

export {
  computeInitialLoadRange,
  dedupeMergeByTime,
  defaultBarsView,
  fetchBarsDelta,
  rangeBeforeOldest,
} from './chartDataLoaders';

export {
  BARS_PER_DAY,
  DELTA_POLL_CADENCE_MS,
  INITIAL_LOAD_DAYS,
  INTERVAL_LABEL,
  INTERVAL_SECONDS,
  INTERVALS,
  RANGE_CHANGE_DEBOUNCE_MS,
  SCROLL_CHUNK_DAYS,
  SCROLL_LOAD_THRESHOLD,
  WS_FOLD_INTERVALS,
} from './chartConstants';

export { foldMinuteBar } from './formingBar';

export {
  EXTENDED_HOURS_INTERVALS,
  deriveMarketSession,
  effectivePhase,
  getExtendedHoursType,
  onUSTradeCalendar,
  onUTCTradeCalendar,
  symbolTradeDate,
  symbolTradeDateOfChartSec,
  tradeDayChartSec,
  venueTradeDate,
  venueTradeDateOfChartSec,
} from './marketSession';
export type { ExtendedHoursType } from './marketSession';

export { useCurrencyDisplay } from './useCurrencyDisplay';
export type { DisplayCurrency } from './useCurrencyDisplay';

export { useLiveBars } from './useLiveBars';

export { chartLocalization, chartVolumeFormat, formatBarVolume, useChartLocalization } from './chartLocale';
