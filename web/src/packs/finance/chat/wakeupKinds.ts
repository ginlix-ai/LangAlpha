/**
 * The wakeup kinds the market adds, as the transcript names them
 * (`ChatPart.wakeups`), with the server's own (`src/packs/finance/wakeups/`).
 */
import type { WakeupRowKind } from '@/packs/slots/chat';
import { priceConditionLabel } from '@/pages/ChatAgent/components/wakeupLabels';
import { PriceAlertGlyph } from './PriceAlertGlyph';
import { isPriceArrival, orderText, priceAlertText, priceSentence } from './wakeupWords';

export const priceWakeups: WakeupRowKind = {
  trigger: (notice, t, locale) => (notice.price ? `${notice.price.symbol} ${priceConditionLabel(notice.price, t, locale)}` : ''),
  clause: (notice, t, locale) => (notice.price ? priceSentence(notice, t, locale) : null),
  row: { claims: isPriceArrival, text: priceAlertText, Glyph: PriceAlertGlyph, marker: 'data-market-alert' },
};

export const orderWakeups: WakeupRowKind = {
  trigger: (notice, t, locale) => (notice.order ? orderText(notice, t, locale) : ''),
  clause: orderText,
  woke: (label, t) => t('chat.wakeups.wokeOrder', { label }),
};
