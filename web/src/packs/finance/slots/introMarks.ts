import { TickerLabel } from '@/components/TickerLogo';
import type { IntroMarksPart } from '@/packs/slots/introMarks';

const introMarks: IntroMarksPart = {
  // The app's own label, logo first, as the price card a market-data tool leaves in chat draws it.
  Ticker: TickerLabel,
};

export default introMarks;
