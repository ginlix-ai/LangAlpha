import type { TFunction } from 'i18next';
import { money } from '@/components/orders/format';
import { ORDER_SIDE_KEY, orderWordKey } from '@/components/orders/labels';
import { clockTime, formatList, mediumDate, mediumDateTime } from '@/lib/format';
import { maskAccountId } from '@/pages/ChatAgent/utils/directTools';
import type { PlanAssetClass, PlanStatus, PlanTerms, StoredTradingPlan } from './types';

// Written out rather than built from the value, so the locale sweep sees every key.
export const PLAN_KIND_KEY: Record<PlanAssetClass, string> = {
  equity: 'tradingPlans:kind.equity',
  option: 'tradingPlans:kind.option',
  future: 'tradingPlans:kind.future',
  crypto: 'tradingPlans:kind.crypto',
  warrant: 'tradingPlans:kind.warrant',
};

export const PLAN_KINDS = Object.keys(PLAN_KIND_KEY) as readonly PlanAssetClass[];

export const PLAN_STATUS_KEY: Record<PlanStatus, string> = {
  proposed: 'tradingPlans:status.proposed',
  active: 'tradingPlans:status.active',
  paused: 'tradingPlans:status.paused',
  stopped: 'tradingPlans:status.stopped',
  rejected: 'tradingPlans:status.rejected',
  refused: 'tradingPlans:status.refused',
};

/** One limit as drawn. `open` marks one the plan leaves off, which is what a
 *  person approving it has to notice. */
export interface PlanLimit {
  field: 'what' | 'side' | 'price' | 'amount' | 'where' | 'until' | 'scope';
  label: string;
  value: string;
  open?: true;
  /** How it reads with no label beside it, null where another limit says it. */
  alone?: string | null;
}

/** Counted in shares: the plan covers stock alone. */
export function isShares(kinds: readonly PlanAssetClass[] | null): boolean {
  return kinds?.length === 1 && kinds[0] === 'equity';
}

/** Kinds whose unit costs its price; a contract costs a multiple of it. */
const UNIT_PRICED: readonly PlanAssetClass[] = ['equity', 'crypto', 'warrant'];

export type SizeTerms = Pick<
  PlanTerms,
  'sides' | 'asset_classes' | 'max_buy_price' | 'min_sell_price' | 'max_quantity' | 'max_value' | 'currency'
>;

/** Where the money limit ends the plan ahead of its count, at the plan's own
 *  price; null where the two agree, or one price does not speak for every order. */
export function moneyEndsAt(terms: SizeTerms): { price: string; units: number } | null {
  const [kind, ...others] = terms.asset_classes ?? [];
  if (!kind || others.length || !UNIT_PRICED.includes(kind)) return null;
  if (terms.sides.includes('sell')) return null;
  const price = terms.max_buy_price;
  if (!price || !terms.max_quantity || !terms.max_value) return null;
  const afford = Number(terms.max_value) / Number(price);
  if (afford >= Number(terms.max_quantity)) return null;
  // Parts of a share are kept, since some brokerages sell them.
  const parts = kind === 'crypto' || afford < 0.01 ? 1e6 : 100;
  const units = Math.floor(afford * parts + 1e-9) / parts;
  return units > 0 ? { price, units } : null;
}

/** A sale can bring in more than its limit price, so a money limit lets none counted in shares out unasked. */
export function sellsAsk(terms: SizeTerms): boolean {
  return terms.sides.includes('sell') && !!terms.max_value;
}

/** The agent's reason, its account masked as the limits under it have it. */
export function shownReason({ reason, terms }: Pick<StoredTradingPlan, 'reason' | 'terms'>): string {
  return terms.account ? reason.replaceAll(terms.account, maskAccountId(terms.account)) : reason;
}

/** Nothing bounds how much it trades, so the whole account is within it. */
export function isWide(terms: PlanTerms): boolean {
  return terms.max_quantity === null && terms.max_value === null;
}

/** A wire value in words, or as it came where the app has none for it. */
function word(map: Readonly<Record<string, string>>, value: string, t: TFunction): string {
  const key = orderWordKey(map, value);
  return key ? t(key) : value;
}

/** When in its last day a plan ends, null when it has the whole of it. */
export function endsAtTime(iso: string, locale: string): string | null {
  const end = new Date(iso);
  return end.getHours() === 23 && end.getMinutes() === 59 ? null : clockTime(end, locale);
}

function listing(terms: PlanTerms, t: TFunction, locale: string): Pick<PlanLimit, 'value' | 'open'> {
  const kinds = terms.asset_classes && formatList(terms.asset_classes.map((k) => word(PLAN_KIND_KEY, k, t)), locale);
  if (terms.symbols) {
    const symbols = formatList(terms.symbols, locale);
    // A ticker is taken for the stock, so another kind on it is said.
    const plain = terms.asset_classes?.length === 1 && ['equity', 'crypto'].includes(terms.asset_classes[0]);
    return { value: plain ? symbols : `${symbols} (${kinds ?? t('tradingPlans:any.kind')})` };
  }
  const markets = terms.markets && formatList(terms.markets.map((m) => m.toUpperCase()), locale);
  const any = kinds ? t('tradingPlans:any.of', { kinds }) : t('tradingPlans:any.instrument');
  return { value: markets ? t('tradingPlans:any.inMarkets', { any, markets }) : any, open: true };
}

/** What the plan allows, a row per question a person asks of it. */
export function planLimits(
  terms: PlanTerms,
  { t, locale, vendorLabel }: { t: TFunction; locale: string; vendorLabel: string },
): PlanLimit[] {
  const buying = terms.sides.includes('buy');
  const selling = terms.sides.includes('sell');
  // A price on one way alone leaves the other open, which is said beside it.
  const priced = !!terms.max_buy_price || !!terms.min_sell_price;
  const halfOpen = priced && ((buying && !terms.max_buy_price) || (selling && !terms.min_sell_price));
  const price = priced ? [
    terms.max_buy_price
      ? t('tradingPlans:price.buy', { price: money(terms.max_buy_price, terms.currency, locale) })
      : buying && t('tradingPlans:price.buyAny'),
    terms.min_sell_price
      ? t('tradingPlans:price.sell', { price: money(terms.min_sell_price, terms.currency, locale) })
      : selling && t('tradingPlans:price.sellAny'),
  ].filter((v): v is string => !!v) : [];
  // "Buy at $400 or less" names the side by itself.
  const sidesInPrice = !terms.allow_short && (!buying || !!terms.max_buy_price) && (!selling || !!terms.min_sell_price);
  const sides = [...terms.sides, ...(terms.allow_short ? ['sell_short'] : [])];
  const until = terms.expires_at
    && (endsAtTime(terms.expires_at, locale) ? mediumDateTime : mediumDate)(new Date(terms.expires_at), locale);
  const shares = isShares(terms.asset_classes);
  const amount = [
    terms.max_quantity
      && t(shares ? 'tradingPlans:amount.shares' : 'tradingPlans:amount.units', { quantity: terms.max_quantity, count: Number(terms.max_quantity) }),
    terms.max_value && t('tradingPlans:amount.value', { value: money(terms.max_value, terms.currency, locale) }),
  ].filter((v): v is string => !!v);
  const where = [terms.brokerage && vendorLabel, terms.account && maskAccountId(terms.account)].filter(Boolean);
  return [
    { field: 'what', label: t('tradingPlans:limit.what'), ...listing(terms, t, locale) },
    {
      field: 'side',
      label: t('tradingPlans:limit.side'),
      value: formatList(sides.map((s) => word(ORDER_SIDE_KEY, s, t)), locale),
      ...(terms.allow_short && { open: true as const }),
      ...(sidesInPrice && { alone: null }),
    },
    price.length
      ? { field: 'price', label: t('tradingPlans:limit.price'), value: price.join(' · '), ...(halfOpen && { open: true as const }) }
      : { field: 'price', label: t('tradingPlans:limit.price'), value: t('tradingPlans:any.price'), open: true },
    amount.length
      ? { field: 'amount', label: t('tradingPlans:limit.amount'), value: amount.join(' · ') }
      : { field: 'amount', label: t('tradingPlans:limit.amount'), value: t('tradingPlans:any.amount'), open: true },
    where.length
      ? { field: 'where', label: t('tradingPlans:limit.where'), value: where.join(' · ') }
      : { field: 'where', label: t('tradingPlans:limit.where'), value: t('tradingPlans:any.brokerage'), open: true },
    until
      ? { field: 'until', label: t('tradingPlans:limit.until'), value: until, alone: t('tradingPlans:until.date', { date: until }) }
      : { field: 'until', label: t('tradingPlans:limit.until'), value: t('tradingPlans:any.time'), alone: t('tradingPlans:until.stopped'), open: true },
    ...(terms.this_workspace_only
      ? []
      : [{ field: 'scope', label: t('tradingPlans:limit.scope'), value: t('tradingPlans:any.workspace'), open: true } as const]),
  ];
}

/** The limits on one line, for a row that names the plan already. */
export function planSentence(limits: readonly PlanLimit[]): string {
  return limits.map((limit) => (limit.alone === undefined ? limit.value : limit.alone)).filter(Boolean).join(' · ');
}

/** One total of a plan: how much of it is taken, as a share of one and in words. */
interface PlanTotal {
  share: number;
  text: string;
}

function planTotals({ terms, used_quantity, used_value }: StoredTradingPlan, t: TFunction, locale: string): PlanTotal[] {
  const total = (used: string | null, limit: string | null, say: (amount: string) => string): PlanTotal[] =>
    used && limit
      ? [{ share: Math.min(Number(used) / Number(limit), 1), text: t('tradingPlans:used', { used: say(used), limit: say(limit) }) }]
      : [];
  return [
    ...total(used_quantity, terms.max_quantity, (n) => n),
    ...total(used_value, terms.max_value, (n) => money(n, terms.currency, locale)),
  ];
}

/** How much of each total is taken, null where the plan has none. */
export function planUsage(plan: StoredTradingPlan, t: TFunction, locale: string): string | null {
  return planTotals(plan, t, locale).map((total) => total.text).join(' · ') || null;
}

/** The total nearest its end, which is the one that will stop the plan. */
export function nearestTotal(plan: StoredTradingPlan, t: TFunction, locale: string): PlanTotal | null {
  return planTotals(plan, t, locale).reduce<PlanTotal | null>((near, total) => (near && near.share >= total.share ? near : total), null);
}
