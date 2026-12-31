import { PLAN_KINDS, type SizeTerms } from './planWords';
import type { PlanAssetClass, PlanSide, PlanTerms } from './types';

/** The limits as a person edits them: text where they type, an empty field for no limit. */
export interface PlanDraft {
  symbols: string;
  kinds: PlanAssetClass[];
  sides: PlanSide[];
  allowShort: boolean;
  buyPrice: string;
  sellPrice: string;
  quantity: string;
  value: string;
  /** As typed, null while the plan's own stands. */
  currency: string | null;
  /** Empty for any. */
  brokerage: string;
  account: string | null;
  /** `YYYY-MM-DD` in the reader's own time, empty for no end. */
  until: string;
  /** The exact end the plan came with, null once a day is picked: that one counts whole. */
  endsAt: string | null;
  thisWorkspaceOnly: boolean;
}

export type PlanProblem = 'needSide' | 'needKind' | 'needCurrency' | 'notNumber' | 'past';

/** What is wrong with a draft, and the field it is wrong in. */
export interface PlanMistake {
  problem: PlanProblem;
  field: keyof PlanDraft;
}

/** A share's price and its option's premium are different numbers, so one price speaks for one kind. */
export const takesPrice = (kinds: readonly PlanAssetClass[]) => kinds.length === 1;

function localDay(iso: string | null): string {
  if (!iso) return '';
  const d = new Date(iso);
  const two = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}`;
}

export function draftOf(terms: PlanTerms): PlanDraft {
  return {
    symbols: terms.symbols?.join(', ') ?? '',
    kinds: terms.asset_classes ?? [...PLAN_KINDS],
    sides: terms.sides,
    allowShort: terms.allow_short,
    buyPrice: terms.max_buy_price ?? '',
    sellPrice: terms.min_sell_price ?? '',
    quantity: terms.max_quantity ?? '',
    value: terms.max_value ?? '',
    currency: null,
    brokerage: terms.brokerage ?? '',
    account: terms.account,
    until: localDay(terms.expires_at),
    endsAt: terms.expires_at,
    thisWorkspaceOnly: terms.this_workspace_only,
  };
}

// A comma only where it groups thousands: read as nothing, the one in "0,5"
// would make the limit ten times what was meant.
const AMOUNT = /^(\d+|\d{1,3}(,\d{3})+)(\.\d+)?$/;

/** A typed amount: null for none, undefined for what is not one. */
function amount(text: string): string | null | undefined {
  const typed = text.trim();
  if (!typed) return null;
  const plain = typed.replaceAll(',', '');
  return AMOUNT.test(typed) && Number(plain) > 0 ? plain : undefined;
}

// Not at a space: an option or a future is written with one.
const symbolsOf = (draft: PlanDraft) => draft.symbols.split(/[,，、;；\n]/).map((s) => s.trim()).filter(Boolean);

/** The currency the draft's limits are in, as its field shows it. The plan's own
 *  goes with its symbols: others say theirs, so for them the field is empty. */
export function currencyOf(draft: PlanDraft, was: PlanTerms): string {
  if (draft.currency !== null) return draft.currency;
  const symbols = symbolsOf(draft);
  return !symbols.length || symbols.join() === (was.symbols ?? []).join() ? was.currency ?? '' : '';
}

/** The draft's size limits as they stand, one that is not an amount left out. */
export function sizeOf(draft: PlanDraft, was: PlanTerms): SizeTerms {
  return {
    sides: draft.sides,
    asset_classes: draft.kinds,
    max_buy_price: amount(draft.buyPrice) ?? null,
    min_sell_price: amount(draft.sellPrice) ?? null,
    max_quantity: amount(draft.quantity) ?? null,
    max_value: amount(draft.value) ?? null,
    currency: currencyOf(draft, was).trim().toUpperCase() || null,
  };
}

/** The limits the draft states over `was`, or the first thing wrong with it.
 *  What the form does not show (the markets of a plan with no symbols) is kept. */
export function termsOf(
  draft: PlanDraft,
  was: PlanTerms,
  now: number,
): { terms: PlanTerms; mistake?: never } | { mistake: PlanMistake; terms?: never } {
  if (!draft.sides.length) return { mistake: { problem: 'needSide', field: 'sides' } };
  if (!draft.kinds.length) return { mistake: { problem: 'needKind', field: 'kinds' } };
  const priced = takesPrice(draft.kinds);
  const buyPrice = priced && draft.sides.includes('buy') ? amount(draft.buyPrice) : null;
  const sellPrice = priced && draft.sides.includes('sell') ? amount(draft.sellPrice) : null;
  const quantity = amount(draft.quantity);
  const value = amount(draft.value);
  const amounts = { buyPrice, sellPrice, quantity, value };
  const odd = (Object.keys(amounts) as (keyof typeof amounts)[]).find((field) => amounts[field] === undefined);
  if (odd) return { mistake: { problem: 'notNumber', field: odd } };
  const symbols = symbolsOf(draft);
  const money = buyPrice || sellPrice || value;
  // None is left to the server, which reads it off the symbols where they say it.
  const currency = money ? currencyOf(draft, was).trim().toUpperCase() || null : null;
  if (money && !currency && !symbols.length) return { mistake: { problem: 'needCurrency', field: 'currency' } };
  let expires = draft.endsAt;
  if (!expires && draft.until) {
    const [y, m, d] = draft.until.split('-').map(Number);
    // The whole of the last day counts, by the reader's own clock.
    expires = new Date(y, m - 1, d, 23, 59, 59).toISOString();
  }
  if (expires && Date.parse(expires) <= now) return { mistake: { problem: 'past', field: 'until' } };
  return {
    terms: {
      ...was,
      sides: draft.sides,
      allow_short: draft.allowShort && draft.sides.includes('sell'),
      asset_classes: draft.kinds.length === PLAN_KINDS.length ? null : draft.kinds,
      symbols: symbols.length ? symbols : null,
      markets: symbols.length ? null : was.markets,
      max_buy_price: buyPrice ?? null,
      min_sell_price: sellPrice ?? null,
      max_quantity: quantity ?? null,
      max_value: value ?? null,
      currency,
      brokerage: draft.brokerage || null,
      account: draft.brokerage && draft.brokerage === was.brokerage ? draft.account : null,
      this_workspace_only: draft.thisWorkspaceOnly,
      expires_at: expires,
    },
  };
}
