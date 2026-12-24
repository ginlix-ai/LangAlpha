import type { OrderAction, OrderState } from '@/pages/ChatAgent/utils/api';

/**
 * The order list's own vocabulary, spelled out as locale keys, one entry per
 * value.
 *
 * Written out rather than built from the value so a term added to the ledger
 * is a compile error here, and so the locale sweep can see all of them: a
 * template-literal key is invisible to it, and these are the words on a row
 * about money that already moved. Only the words no other surface draws are
 * here. The words an order is made of (side, type, duration, session, asset
 * class), the status words and the mode words are shared with the chat card
 * in `@/components/orders`.
 */

export const ORDER_STATE_KEY: Record<OrderState, string> = {
  open: 'orders:state.open',
  filled: 'orders:state.filled',
  unfilled: 'orders:state.unfilled',
  handed_off: 'orders:state.handedOff',
};

export const ORDER_ACTION_KEY: Record<OrderAction, string> = {
  place: 'orders:action.place',
  replace: 'orders:action.replace',
  cancel: 'orders:action.cancel',
  confirm: 'orders:action.confirm',
  stage: 'orders:action.stage',
  unstage: 'orders:action.unstage',
  exercise: 'orders:action.exercise',
  cancel_exercise: 'orders:action.cancel_exercise',
  watch: 'orders:action.watch',
};

/**
 * The calls about an order already placed. A row about one is titled with the
 * call as well as the order: "Sell 25 AAPL" beside "Broker rejected" says the
 * sale was turned down, when it was the cancellation.
 */
export const AMENDS: ReadonlySet<OrderAction> = new Set(['replace', 'cancel', 'confirm', 'unstage', 'cancel_exercise']);

/** An amendment in a row's or a timeline's words: asked, since a broker that
 *  answers one with nothing leaves nobody knowing whether it took. */
export const AMENDMENT_KEY: Partial<Record<OrderAction, string>> = {
  replace: 'orders:amendment.replace',
  cancel: 'orders:amendment.cancel',
  unstage: 'orders:amendment.cancel',
};
