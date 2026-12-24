/**
 * The wakeup kinds the market adds, as the transcript names them
 * (`ChatPart.wakeups`), with the server's own (`src/packs/finance/wakeups/`).
 */
import type { WakeupRowKind } from '@/packs/slots/chat';
import { priceKind } from '../wakeups/kinds';
import { PriceAlertGlyph } from './PriceAlertGlyph';
import { isPriceArrival, orderText, priceAlertText, priceSentence } from './wakeupWords';

export const priceWakeups: WakeupRowKind = {
  trigger: (notice, t, locale) => priceKind.trigger(notice, t, locale),
  clause: (notice, t, locale) => (notice.price ? priceSentence(notice, t, locale) : null),
  row: { claims: isPriceArrival, text: priceAlertText, Glyph: PriceAlertGlyph, marker: 'data-market-alert' },
};

export const orderWakeups: WakeupRowKind = {
  trigger: (notice, t, locale) => (notice.order ? orderText(notice, t, locale) : ''),
  clause: orderText,
  woke: (label, t) => t('chatView:chat.wakeups.wokeOrder', { label }),
};
