/**
 * The quote wall behind the page loader: index, futures, FX, rates and crypto
 * symbols with plausible static prices. Set dressing only: the values are
 * frozen, drawn `aria-hidden`, never live data.
 */
const QUOTES: Array<[string, string]> = [
  ['AAPL', '227.15'], ['MSFT', '512.30'], ['NVDA', '171.42'], ['GOOG', '201.88'],
  ['AMZN', '228.51'], ['META', '712.04'], ['TSLA', '316.70'], ['AVGO', '274.92'],
  ['JPM', '289.11'], ['XOM', '112.44'], ['V', '357.20'], ['WMT', '98.41'],
  ['LLY', '781.22'], ['MA', '559.43'], ['JNJ', '156.72'], ['PG', '161.33'],
  ['HD', '367.85'], ['COST', '989.52'], ['ORCL', '244.61'], ['CRM', '268.94'],
  ['BAC', '47.32'], ['KO', '70.14'], ['PEP', '134.55'], ['CSCO', '68.91'],
  ['MRK', '81.44'], ['ABBV', '188.23'], ['NFLX', '1287.40'], ['AMD', '158.33'],
  ['INTC', '22.91'], ['QCOM', '163.72'], ['TXN', '214.53'], ['IBM', '283.44'],
  ['GE', '254.11'], ['CAT', '414.22'], ['BA', '214.93'], ['SPX', '6285.30'],
  ['NDX', '22870.10'], ['DJI', '44650.70'], ['RUT', '2248.60'], ['VIX', '16.42'],
  ['ES', '6301.25'], ['NQ', '22945.50'], ['CL', '68.45'], ['GC', '3352.60'],
  ['SI', '36.92'], ['HG', '5.58'], ['ZN', '111.05'], ['BTC', '117850'],
  ['ETH', '2975.40'], ['EURUSD', '1.1690'], ['USDJPY', '147.42'], ['GBPUSD', '1.3490'],
  ['US10Y', '4.42'], ['US2Y', '3.88'], ['DAX', '23412.5'], ['N225', '39820.2'],
  ['HSI', '24102.8'], ['STOXX', '543.2'], ['FTSE', '8921.4'], ['KOSPI', '3182.5'],
];

/** A tiny seeded LCG stands in for Math.random so the wall is identical on every render. */
function quoteTokens(): string[] {
  let seed = 11;
  const rand = () => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed / 0x7fffffff;
  };
  return QUOTES.map(([sym, px]) => `${sym} ${px} ${rand() < 0.5 ? '▲' : '▼'}${(0.02 + rand() * 2.4).toFixed(2)}%`);
}

export const LOADING_WALL: readonly string[] = quoteTokens();
