import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { Input } from '@/components/ui/input';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useLocale } from '@/hooks/useLocale';
import { currencyMark } from '@/lib/bars';
import { signedFixed2 } from '@/lib/format';
import { cn } from '@/lib/utils';
import FormRow from '@/pages/Automations/components/FormRow';
import OptionSelect from '@/pages/Automations/components/OptionSelect';
import type { FormPatch, FormState } from '@/pages/Automations/utils/form';
import {
  MIN_COOLDOWN_MINUTES,
  PRICE_CONDITION_TYPES,
  PRICE_REFERENCE_OPTIONS,
  RETRIGGER_MODES,
  distanceLabel,
  formatQuoted,
  isPctCondition,
  listedIn,
  quoteMove,
} from './price';
import { formToPriceConfig } from './priceForm';
import { PriceMeter } from './PriceMeter';
import TickerAutocomplete from './TickerAutocomplete';
import { usePriceWatch } from './usePriceWatch';
import '@/pages/Automations/components/MeterTrack.css';

/** A price watch's mark: the meter, a point short of the line that fires. */
export function MeterMark() {
  return (
    <span className="automation-meter-track automations-cadence-track" aria-hidden="true">
      <span className="automation-meter-gap" style={{ left: '30%', width: '42%' }} />
      <span className="automation-meter-threshold" style={{ left: '72%' }} />
      <span className="automation-meter-dot" style={{ left: '30%' }} />
    </span>
  );
}

/** The ticker, the kind of move, and how far it has to go. */
export function PriceFields({ form, patch }: { form: FormState; patch: FormPatch }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const pct = isPctCondition(form.price_condition_type);
  // Read off the ticker alone, as the saved alert's line is, so the mark is
  // there on the keystroke that names a listing.
  const mark = currencyMark(listedIn(formToPriceConfig(form)).currency, locale);
  return (
    <div className="flex flex-wrap items-center gap-2">
      <TickerAutocomplete
        label={t('automation:priceSymbol')}
        value={form.price_symbol}
        onChange={(symbol) => patch('price_symbol', symbol)}
      />
      <OptionSelect
        aria-label={t('automation:priceCondition')}
        value={form.price_condition_type}
        options={PRICE_CONDITION_TYPES}
        onChange={(type) => patch('price_condition_type', type)}
        className="w-44"
      />
      <div className="relative w-32">
        <Input
          type="number"
          step="any"
          min={0}
          aria-label={t('automation:priceValue')}
          value={form.price_value}
          onChange={(e) => patch('price_value', e.target.value)}
          placeholder={pct ? '5' : '150.00'}
          required
          className={cn('automation-form-level font-mono tabular-nums', pct && 'pr-7')}
          // The field is monospaced, so the mark's length is its width.
          style={!pct && mark ? { paddingLeft: `calc(1rem + ${mark.length}ch)` } : undefined}
        />
        <span className={cn('automation-mono automation-form-unit', pct ? 'right-2.5' : 'left-2.5')} aria-hidden="true">
          {pct ? '%' : mark}
        </span>
      </div>
      {/* One unit, so a wrap never strands the reference on a line alone. */}
      {pct && (
        <span className="flex items-center gap-2">
          <span className="automation-form-joiner">{t('automation:pctFrom')}</span>
          <OptionSelect
            aria-label={t('automation:priceReference')}
            value={form.price_reference}
            options={PRICE_REFERENCE_OPTIONS}
            onChange={(reference) => patch('price_reference', reference)}
            className="w-40"
          />
        </span>
      )}
    </div>
  );
}

/** Once a ticker is picked the line shows where it trades, before any level
 *  is set; with a level it becomes the meter. A ticker the quote layer has
 *  nothing for says so, which is the typo check the field otherwise lacks. */
export function PriceReadout({ form }: { form: FormState }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const cfg = useMemo(() => formToPriceConfig(form), [form]);
  const watch = usePriceWatch(cfg);

  if (watch.reading) {
    return (
      <div className="automation-form-meter">
        <p className="automation-form-readout">{distanceLabel(watch.reading, t, locale)}</p>
        <PriceMeter reading={watch.reading} symbol={cfg.symbol} />
      </div>
    );
  }

  if (watch.symbol && watch.quote?.price) {
    const move = quoteMove(cfg, watch.quote);
    return (
      <p className="automation-form-readout automation-form-quote">
        <span className="automation-mono automation-form-quote-symbol">{watch.symbol}</span>
        <span className="automation-mono automation-form-quote-price">
          {formatQuoted(watch.quote.price, listedIn(cfg, watch.quote), locale)}
        </span>
        {move && (
          <span>
            <span
              className="automation-mono"
              style={{ color: move.pct >= 0 ? 'var(--color-profit)' : 'var(--color-loss)' }}
            >
              {signedFixed2(move.pct, locale)}%
            </span>{' '}
            {t(move.from === 'day_open' ? 'automation:quoteSinceOpen' : 'automation:quoteToday')}
          </span>
        )}
      </p>
    );
  }

  if (watch.symbol && !watch.settled) {
    return (
      <p className="automation-form-readout automation-form-quote">
        <span className="automation-mono automation-form-quote-symbol">{watch.symbol}</span>
        <span aria-hidden="true">…</span>
      </p>
    );
  }

  return (
    <p className="automation-form-readout">
      {watch.symbol ? t('automation:noQuote', { symbol: watch.symbol }) : t('automation:priceHint')}
    </p>
  );
}

/** Whether it fires once or keeps watching, and how long it rests between firings. */
export function RetriggerRows({ form, patch, idPrefix }: { form: FormState; patch: FormPatch; idPrefix: string }) {
  const { t } = useTranslation();
  const ids = { retrigger: `${idPrefix}-retrigger`, cooldown: `${idPrefix}-cooldown` };
  return (
    <>
      <FormRow label={t('automation:priceRetrigger')} labelId={ids.retrigger}>
        <SegmentedControl
          labelledBy={ids.retrigger}
          value={form.price_retrigger_mode}
          onChange={(mode) => patch('price_retrigger_mode', mode)}
          options={RETRIGGER_MODES.map((opt) => ({ value: opt.value, label: t(opt.labelKey) }))}
        />
      </FormRow>

      {form.price_retrigger_mode === 'recurring' && (
        <FormRow label={t('automation:priceCooldown')} htmlFor={ids.cooldown}>
          <div className="flex items-center gap-2">
            <Input
              id={ids.cooldown}
              type="number"
              min={MIN_COOLDOWN_MINUTES}
              value={form.price_cooldown_minutes}
              onChange={(e) => patch('price_cooldown_minutes', e.target.value)}
              className="w-28 font-mono tabular-nums"
            />
            <span className="automation-form-joiner">{t('automation:minutes')}</span>
          </div>
          <p className="automation-form-readout">{t('automation:cooldownHint')}</p>
        </FormRow>
      )}
    </>
  );
}
