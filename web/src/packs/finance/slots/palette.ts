import type { PalettePart } from '@/packs/slots/palette';
import { TickerMark } from '../palette/TickerFigures';
import { TickerPreview } from '../palette/TickerPreview';
import { TICKERS } from '../palette/kind';
import { tickerRow } from '../palette/tickerRow';
import { useTickerReadings } from '../palette/useTickerReadings';
import { useTickers } from '../palette/useTickers';

const palette: PalettePart = {
  kinds: {
    [TICKERS]: {
      words: (t) => ({
        kind: t('commandPalette:palette.scope.kinds.tickers'),
        prefix: t('commandPalette:palette.prefixes.tickers'),
        placeholder: t('commandPalette:palette.scope.placeholders.tickers'),
        group: t('commandPalette:palette.group.tickers'),
        hint: t('commandPalette:palette.scope.tickersHint'),
      }),
      useFind: useTickers,
      Mark: TickerMark,
      useReadings: useTickerReadings,
      Preview: TickerPreview,
      about: {
        row: (symbol, v) => tickerRow(symbol, '', undefined, v, { inView: true }),
        words: (symbol, t) => ({
          head: t('commandPalette:palette.group.ticker'),
          threads: t('commandPalette:palette.group.threadsOn', { symbol }),
          placeholder: t('commandPalette:palette.narrowPlaceholder', { symbol }),
        }),
      },
    },
  },
};

export default palette;
