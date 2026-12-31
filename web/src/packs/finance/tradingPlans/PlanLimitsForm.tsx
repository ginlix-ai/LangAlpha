import { useEffect, useId, useState, type ReactNode } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { apiErrorStatus, apiValidationErrors } from '@/api/errors';
import { ORDER_SIDE_KEY } from '@/components/orders/labels';
import { ChipGroup } from '@/components/ui/chip-group';
import { CheckboxChoice } from '@/components/ui/choice';
import { Input } from '@/components/ui/input';
import { useLocale } from '@/hooks/useLocale';
import { useBrokers } from '@/packs/finance/welcome/useBrokers';
import { cn } from '@/lib/utils';
import { maskAccountId } from '@/pages/ChatAgent/utils/directTools';
import { MoneyFirst } from './PlanLimits';
import { ShortSales } from './ShortSales';
import { currencyOf, draftOf, sizeOf, takesPrice, termsOf, type PlanDraft, type PlanProblem } from './planForm';
import { PLAN_KINDS, PLAN_KIND_KEY, endsAtTime, isShares } from './planWords';
import { useUpdatePlanTerms } from './useTradingPlans';
import type { PlanSide, TradingPlan } from './types';

const WRONG = 'aria-invalid:border-(--color-loss)';

const PROBLEM_KEY: Record<PlanProblem, string> = {
  needSide: 'tradingPlans:form.needSide',
  needKind: 'tradingPlans:form.needKind',
  needCurrency: 'tradingPlans:form.needCurrency',
  notNumber: 'tradingPlans:form.notNumber',
  past: 'tradingPlans:form.past',
};

/** What stopped a save, in words, and the field to put right where one is to blame. */
interface Trouble {
  text: string;
  field?: keyof PlanDraft;
}

/** The server's name for each field a refusal can be about. */
const FIELD_OF: Readonly<Record<string, keyof PlanDraft>> = {
  symbols: 'symbols',
  max_buy_price: 'buyPrice',
  min_sell_price: 'sellPrice',
  max_quantity: 'quantity',
  max_value: 'value',
  currency: 'currency',
};

/** Why the server would not take these limits: the checks only it can make. */
function refusal(err: unknown, t: TFunction): Trouble {
  if (apiErrorStatus(err) === 409) return { text: t('tradingPlans:form.answered') };
  const first = apiValidationErrors(err)[0];
  const field = first?.field ? FIELD_OF[first.field] : undefined;
  switch (first?.type) {
    case 'plan_currency_mixed':
      return { text: t('tradingPlans:form.currencyMixed', { currencies: first.ctx.currencies }), field: 'symbols' };
    case 'plan_currency_missing':
      return { text: t('tradingPlans:form.needCurrency'), field: 'currency' };
    case 'plan_symbol':
      return { text: t('tradingPlans:form.badSymbol', { symbol: first.ctx.symbol }), field: 'symbols' };
    case 'plan_symbol_crypto':
      return { text: t('tradingPlans:form.isCrypto', { symbol: first.ctx.symbol }), field: 'symbols' };
    case 'plan_symbol_not_crypto':
      return { text: t('tradingPlans:form.notCrypto', { symbol: first.ctx.symbol }), field: 'symbols' };
    case 'too_long':
      return { text: t('tradingPlans:form.tooManySymbols', { max: first.ctx.max_length }), field };
    case 'decimal_max_digits':
    case 'decimal_max_places':
    case 'decimal_whole_digits':
      return { text: t('tradingPlans:form.tooLong'), field };
    case 'string_pattern_mismatch':
      return { text: t('tradingPlans:form.currencyCode'), field };
    default:
      return { text: t('tradingPlans:form.saveFailed') };
  }
}

function Field({ id, label, hint, children }: { id: string; label: string; hint?: string; children: ReactNode }) {
  return (
    <div className="min-w-0">
      <label htmlFor={id} className="mb-1 block text-xs text-(--color-text-secondary)">{label}</label>
      {children}
      {hint && <p id={`${id}-hint`} className="mt-1 text-xs text-(--color-text-tertiary)">{hint}</p>}
    </div>
  );
}

/** A row of pills under its own question; the group is named by it rather than labelled. */
function Pills({ label, children }: { label: string; children: (labelledBy: string) => ReactNode }) {
  const id = useId();
  return (
    <div>
      <p id={id} className="mb-1.5 text-xs text-(--color-text-secondary)">{label}</p>
      {children(id)}
    </div>
  );
}

/**
 * The limits as fields, in the plan's own card. Saving writes them to the plan
 * while it waits and nothing else: approving stays its own click on the card,
 * over the limits as they were saved.
 */
export function PlanLimitsForm({ plan, onSaved, onDone }: { plan: TradingPlan; onSaved?: () => void; onDone: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const formId = useId();
  const idOf = (field: keyof PlanDraft) => `${formId}-${field}`;
  // The limits as they were when the form opened, which a save elsewhere does not move under it.
  const [was] = useState(plan.terms);
  const [draft, setDraft] = useState(() => draftOf(was));
  const [problem, setProblem] = useState<Trouble | null>(null);
  const update = useUpdatePlanTerms(plan.plan_id);
  const { connected } = useBrokers();
  useEffect(() => document.getElementById(`${formId}-symbols`)?.focus(), [formId]);
  useEffect(() => {
    if (!problem) return;
    const at = document.getElementById(`${formId}-${problem.field ?? 'save'}`);
    // A row of pills is a group, whose first pill takes the focus for it.
    (at?.querySelector('input') ?? at)?.focus();
  }, [formId, problem]);
  const set = (change: Partial<PlanDraft>) => { setDraft((now) => ({ ...now, ...change })); setProblem(null); };

  const brokers = connected.flatMap(({ row, b }) => (row ? [{ value: row.name, label: b.label }] : []));
  if (draft.brokerage && !brokers.some((b) => b.value === draft.brokerage)) {
    brokers.push({ value: draft.brokerage, label: draft.brokerage });
  }
  const priced = takesPrice(draft.kinds);
  const endsAt = draft.endsAt && endsAtTime(draft.endsAt, locale);
  const money = draft.value || (priced && (draft.buyPrice || draft.sellPrice));

  const save = () => {
    const read = termsOf(draft, was, Date.now());
    if (read.mistake) {
      setProblem({ text: t(PROBLEM_KEY[read.mistake.problem]), field: read.mistake.field });
      return;
    }
    update.mutate(read.terms, { onSuccess: () => { onSaved?.(); onDone(); }, onError: (err) => setProblem(refusal(err, t)) });
  };

  /** What a text field needs to be found by its label, its hint and what is wrong with it. */
  const input = (field: keyof PlanDraft, hint = false) => {
    const isWrong = problem?.field === field;
    return {
      id: idOf(field),
      'aria-invalid': isWrong || undefined,
      'aria-describedby': [hint && `${idOf(field)}-hint`, isWrong && `${formId}-problem`].filter(Boolean).join(' ') || undefined,
    };
  };

  /** The same for a row of pills, which is named by its question. */
  const group = (field: 'sides' | 'kinds') => ({
    id: idOf(field),
    describedBy: problem?.field === field ? `${formId}-problem` : undefined,
  });

  const amountField = (key: 'buyPrice' | 'sellPrice' | 'quantity' | 'value', label: string) => (
    <Field id={idOf(key)} label={label}>
      <Input
        {...input(key)}
        inputMode="decimal"
        value={draft[key]}
        placeholder={t('tradingPlans:form.noLimit')}
        onChange={(e) => set({ [key]: e.target.value })}
        className={cn('tabular-nums', WRONG)}
      />
    </Field>
  );

  return (
    <form
      data-testid="plan-limits-form"
      onSubmit={(e) => { e.preventDefault(); save(); }}
    >
      {/* What is being saved is what is on screen: nothing changes under it. */}
      <fieldset disabled={update.isPending} className="flex min-w-0 flex-col gap-3.5 disabled:opacity-60">
        <Field id={idOf('symbols')} label={t('tradingPlans:form.symbols')} hint={t('tradingPlans:form.symbolsHint')}>
          <Input
            {...input('symbols', true)}
            value={draft.symbols}
            autoCapitalize="characters"
            autoComplete="off"
            spellCheck={false}
            onChange={(e) => set({ symbols: e.target.value })}
            className={WRONG}
          />
        </Field>
        <Pills label={t('tradingPlans:form.sides')}>
          {(id) => (
            <ChipGroup<PlanSide>
              {...group('sides')}
              labelledBy={id}
              values={draft.sides}
              onChange={(sides) => set({ sides })}
              options={(['buy', 'sell'] as const).map((value) => ({ value, label: t(ORDER_SIDE_KEY[value]) }))}
            />
          )}
        </Pills>
        <Pills label={t('tradingPlans:form.kinds')}>
          {(id) => (
            <ChipGroup
              {...group('kinds')}
              labelledBy={id}
              values={draft.kinds}
              onChange={(kinds) => set({ kinds })}
              options={PLAN_KINDS.map((value) => ({ value, label: t(PLAN_KIND_KEY[value]) }))}
            />
          )}
        </Pills>
        <div className="grid gap-3 grid-cols-[repeat(auto-fit,minmax(9.5rem,1fr))]">
          {priced && draft.sides.includes('buy') && amountField('buyPrice', t('tradingPlans:form.buyPrice'))}
          {priced && draft.sides.includes('sell') && amountField('sellPrice', t('tradingPlans:form.sellPrice'))}
          {amountField('quantity', t(isShares(draft.kinds) ? 'tradingPlans:form.shares' : 'tradingPlans:form.quantity'))}
          {amountField('value', t('tradingPlans:form.value'))}
          {money && (
            <Field id={idOf('currency')} label={t('tradingPlans:form.currency')}>
              <Input
                {...input('currency')}
                value={currencyOf(draft, was)}
                maxLength={5}
                autoCapitalize="characters"
                autoComplete="off"
                onChange={(e) => set({ currency: e.target.value })}
                className={WRONG}
              />
            </Field>
          )}
          <Field id={idOf('until')} label={t('tradingPlans:form.until')} hint={endsAt ? t('tradingPlans:form.endsAt', { time: endsAt }) : undefined}>
            <Input
              {...input('until', !!endsAt)}
              type="date"
              value={draft.until}
              onChange={(e) => set({ until: e.target.value, endsAt: null })}
              className={WRONG}
            />
          </Field>
        </div>
        {!priced && draft.kinds.length > 0 && (
          <p className="-mt-1 text-xs text-(--color-text-tertiary)">{t('tradingPlans:form.priceOneKind')}</p>
        )}
        {brokers.length > 0 && (
          <Pills label={t('tradingPlans:form.brokerage')}>
            {(id) => (
              <ChipGroup
                mode="single"
                name={formId}
                labelledBy={id}
                value={draft.brokerage}
                onChange={(brokerage) => set({ brokerage })}
                options={[{ value: '', label: t('tradingPlans:form.anyBrokerage') }, ...brokers]}
              />
            )}
          </Pills>
        )}
        {draft.sides.includes('sell') && (
          <ShortSales
            mode={was.mode}
            terms={sizeOf(draft, was)}
            allowed={draft.allowShort}
            onChange={(allowShort) => set({ allowShort })}
          />
        )}
        <div className="flex flex-wrap gap-x-5 gap-y-2">
          {was.account && draft.brokerage === was.brokerage && (
            <CheckboxChoice
              checked={draft.account !== null}
              onCheckedChange={(on) => set({ account: on ? was.account : null })}
              className="tap-target items-center gap-2 rounded text-xs"
            >
              <span>{t('tradingPlans:form.account', { account: maskAccountId(was.account) })}</span>
            </CheckboxChoice>
          )}
          <CheckboxChoice
            checked={draft.thisWorkspaceOnly}
            onCheckedChange={(thisWorkspaceOnly) => set({ thisWorkspaceOnly })}
            className="tap-target items-center gap-2 rounded text-xs"
          >
            <span>{t('tradingPlans:form.thisWorkspace')}</span>
          </CheckboxChoice>
        </div>
        {problem && <p id={`${formId}-problem`} role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{problem.text}</p>}
      </fieldset>
      <div className="mt-3.5 flex flex-wrap items-center justify-end gap-2">
        {/* Beside the buttons, so it comes and goes with the typing and moves no field. */}
        {!problem && <MoneyFirst terms={sizeOf(draft, was)} className="min-w-0 flex-1 basis-64" />}
        <div className="flex shrink-0 items-center gap-2">
          <button
            type="button"
            onClick={onDone}
            disabled={update.isPending}
            className="press tap-target rounded-md px-4 py-1.5 text-sm font-medium text-(--color-text-secondary) hover:bg-(--color-bg-hover) disabled:opacity-50"
          >
            {t('common.cancel')}
          </button>
          <button
            id={`${formId}-save`}
            type="submit"
            disabled={update.isPending}
            className="press tap-target rounded-md bg-(--color-btn-primary-bg) px-4 py-1.5 text-sm font-medium text-(--color-btn-primary-text) hover:brightness-110 disabled:opacity-50"
          >
            {update.isPending ? t('common.saving') : t('tradingPlans:form.save')}
          </button>
        </div>
      </div>
    </form>
  );
}
