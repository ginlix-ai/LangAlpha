import type { WakeupsPart } from '@/packs/slots/wakeups';
import { orderKind, priceKind } from '../wakeups/kinds';
import { noticeFields, priceTargets } from '../wakeups/notices';

const wakeups: WakeupsPart = {
  // The server's kinds of the finance pack (`src/packs/finance/wakeups/`).
  kinds: { price: priceKind, order: orderKind },
  noticeFields,
  legacyTarget: priceTargets,
};

export default wakeups;
