import type { TriggerForm } from '@/packs/slots/automationForms';
import type { FormProblem, FormState } from '@/pages/Automations/utils/form';
import type { Automation } from '@/types/automation';
import { MIN_COOLDOWN_MINUTES, isIndexSymbol, isPctCondition, isValidSymbol, normalizeSymbol } from './price';
import type { PriceCondition, PriceFormFields, PriceTriggerConfig } from './types';

/** The price fields as a new form holds them. */
const PRICE_DEFAULTS: PriceFormFields = {
  price_symbol: '',
  price_index_symbol: null,
  price_condition_type: 'price_above',
  price_value: '',
  price_reference: 'previous_close',
  price_retrigger_mode: 'one_shot',
  price_cooldown_minutes: '',
};

const CONDITION_FIELDS = ['price_condition_type', 'price_value', 'price_reference'] as const;
const RETRIGGER_FIELDS = ['price_retrigger_mode', 'price_cooldown_minutes'] as const;

/** The fields a price trigger is built from. */
const PRICE_FIELDS = ['price_symbol', ...CONDITION_FIELDS, ...RETRIGGER_FIELDS] as const;

/** The price fields as a price automation sets them. */
function readPriceFields(automation: Automation): PriceFormFields {
  // Read as far as it goes: a config the agent wrote may lack a part.
  const tc = automation.trigger_config as Partial<PriceTriggerConfig> | null;
  const condition = tc?.conditions?.[0];
  // A config written before retrigger modes were renamed still says 'cooldown'.
  const mode: string | undefined = tc?.retrigger?.mode;
  const cooldown = tc?.retrigger?.cooldown_seconds;
  return {
    price_symbol: tc?.symbol ?? '',
    price_index_symbol: tc?.market === 'index' ? (tc.symbol ?? null) : null,
    price_condition_type: condition?.type ?? 'price_above',
    price_value: condition?.value != null ? String(condition.value) : '',
    price_reference: condition?.reference ?? 'previous_close',
    price_retrigger_mode: mode === 'recurring' || mode === 'cooldown' ? 'recurring' : 'one_shot',
    price_cooldown_minutes: cooldown ? String(Math.round(cooldown / 60)) : '',
  };
}

/** The cooldown as whole minutes, or null when none was typed. The validator
 *  and the serializer both read it here, because a number field hands over
 *  `1e3` as typed and `parseInt` reads that as 1. */
function cooldownMinutes(text: string): number | null {
  const trimmed = text.trim();
  const mins = Number(trimmed);
  return trimmed && Number.isInteger(mins) ? mins : null;
}

/** The server's rules for a price trigger. */
function validatePrice(form: FormState): FormProblem | null {
  if (!isValidSymbol(form.price_symbol)) return { messageKey: 'automation:priceSymbolInvalid', section: 'when' };
  const level = Number(form.price_value);
  if (!form.price_value.trim() || !Number.isFinite(level) || level <= 0) {
    return { messageKey: 'automation:priceValuePositive', section: 'when' };
  }
  if (form.price_retrigger_mode === 'recurring' && form.price_cooldown_minutes.trim()) {
    const mins = cooldownMinutes(form.price_cooldown_minutes);
    if (mins === null || mins < MIN_COOLDOWN_MINUTES) {
      return { messageKey: 'automation:cooldownTooShort', section: 'more' };
    }
  }
  return null;
}

/** The price fields of the form as the trigger config the server stores, so
 *  the form can preview exactly what it will save. */
export function formToPriceConfig(form: FormState): PriceTriggerConfig {
  const type = form.price_condition_type;
  const condition: PriceCondition = { type, value: parseFloat(form.price_value) || 0 };
  if (isPctCondition(type)) condition.reference = form.price_reference;

  const retrigger: PriceTriggerConfig['retrigger'] = { mode: form.price_retrigger_mode };
  if (retrigger.mode === 'recurring') {
    const mins = cooldownMinutes(form.price_cooldown_minutes);
    if (mins !== null && mins >= MIN_COOLDOWN_MINUTES) retrigger.cooldown_seconds = mins * 60;
  }

  const symbol = normalizeSymbol(form.price_symbol);
  return {
    symbol,
    ...(isIndexSymbol(symbol) || symbol === form.price_index_symbol ? { market: 'index' as const } : {}),
    conditions: [condition],
    retrigger,
  };
}

/**
 * The saved trigger with the form's changes laid over it. The form edits one
 * condition and rounds the cooldown to minutes, so the config rebuilt from
 * the form would drop any further condition the agent wrote, an explicit
 * market, and a cooldown that is not whole minutes. Only the parts the reader
 * changed are taken from it.
 */
function mergePriceConfig(
  saved: PriceTriggerConfig,
  edited: PriceTriggerConfig,
  form: FormState,
  initial: FormState,
): PriceTriggerConfig {
  const out: PriceTriggerConfig = { ...saved, conditions: [...saved.conditions] };
  if (form.price_symbol !== initial.price_symbol) {
    out.symbol = edited.symbol;
    if (edited.market) out.market = edited.market;
    else delete out.market;
  }
  if (CONDITION_FIELDS.some((k) => form[k] !== initial[k])) out.conditions[0] = edited.conditions[0];
  if (RETRIGGER_FIELDS.some((k) => form[k] !== initial[k])) out.retrigger = edited.retrigger;
  return out;
}

/** How a template's instruction names its ticker. Only a price trigger has
 *  a symbol to fill it with. */
const SYMBOL_PLACEHOLDER = '{symbol}';

/** The instruction with the ticker filled in, whatever the trigger: a form
 *  that once held a symbol keeps it. */
export function fillSymbol(form: FormState, instruction: string): string {
  const symbol = normalizeSymbol(form.price_symbol);
  return symbol ? instruction.replaceAll(SYMBOL_PLACEHOLDER, symbol) : instruction;
}

/** Saved unfilled, the agent would be asked about "{symbol}" itself. */
export function checkSymbolFilled(form: FormState): FormProblem | null {
  return fillSymbol(form, form.instruction).includes(SYMBOL_PLACEHOLDER)
    ? { messageKey: 'automation:instructionSymbolUnfilled', section: 'instruction' }
    : null;
}

/** The price trigger as the form reads and writes it. */
export const priceForm: TriggerForm = {
  defaults: PRICE_DEFAULTS,
  read: readPriceFields,
  fields: PRICE_FIELDS,
  validate: validatePrice,
  body: (form) => ({ trigger_config: formToPriceConfig(form) }),
  update: (form, initial, saved) => {
    const edited = formToPriceConfig(form);
    const kept = saved.trigger_config as PriceTriggerConfig | null;
    return { trigger_config: kept ? mergePriceConfig(kept, edited, form, initial) : edited };
  },
};
