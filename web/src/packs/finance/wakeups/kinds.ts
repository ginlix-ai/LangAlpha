/**
 * The wakeup kinds the market adds, as the Status panel, the tray and the
 * listing read them (`WakeupsPart.kinds`); the transcript's words for them
 * are `chat/wakeupKinds.ts`.
 */
import type { WakeupKindEntry } from '@/packs/slots/wakeups';
import {
  armedPrice, awayLabel, awayPercent, distanceLabel, isMove, orderOutcomeLabel, priceConditionLabel, priceDistance, priceFormat,
} from './words';

export const priceKind: WakeupKindEntry = {
  trigger: (w, t, locale) => (w.price ? `${w.price.symbol} ${priceConditionLabel(w.price, t, locale)}` : ''),
  lapsesAs: 'lapsed',
  firedDetail: (w, _t, locale) => (w.price?.fired_price != null ? priceFormat(w.price.fired_price, locale) : null),
  // A move off the previous close is measured from the close of its ticker's
  // last session, so its level is set anew when a session rolls over, in
  // whatever market the ticker trades. The thread's quotes carry the price,
  // never the level.
  rereads: (w) => armedPrice(w)?.pct_from === 'previous_close',
  chipNote: (w, readings, t, locale) => {
    const price = armedPrice(w);
    const distance = price && priceDistance(price, readings.wakeupPrice?.(price.symbol) ?? null);
    if (!price || !distance || !(distance.away > 0)) return null;
    return { text: `${price.symbol} ${awayLabel(distance, t, locale)}`, short: awayPercent(distance, locale), distance: distance.away };
  },
  // Read at the price the thread reads for its ticker, which follows it closer
  // than the listing does, else at the monitor's last reading. A move names
  // the level it works out to, which its own words do not.
  listLine: (w, readings, t, locale) => {
    const price = armedPrice(w);
    const distance = price && priceDistance(price, readings.wakeupPrice?.(price.symbol) ?? null);
    if (!price || !distance) return null;
    return { text: distanceLabel(distance, isMove(price), t, locale), progress: distance.progress };
  },
};

export const orderKind: WakeupKindEntry = {
  // Each surface composes an order's words with what it knows of the order.
  trigger: () => '',
  label: (w, t) => t('chatView:chat.wakeups.labelOrder', { order: w.order?.summary ?? '' }),
  lapsesAs: 'expired',
  firedDetail: (w, t, locale) => (w.order ? orderOutcomeLabel(w.order, t, locale) : null),
};
