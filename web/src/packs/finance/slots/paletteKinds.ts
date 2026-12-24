import type { PaletteKindsPart } from '@/packs/slots/paletteKinds';
import { TICKERS } from '../palette/kind';

const paletteKinds: PaletteKindsPart = {
  // First among the prefixes, as `$` has always been listed.
  kinds: [{ kind: TICKERS, prefix: '$', place: 'start' }],
};

export default paletteKinds;
