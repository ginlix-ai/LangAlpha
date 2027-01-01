import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useToast } from '@/components/ui/use-toast';
import { useTradingPermission, useUpdateTradingPermission } from '@/hooks/useTradingPermission';
import type { OrderRationaleRule } from '@/types/api';

// Written out rather than built from the value, so the locale sweep sees every key.
const RULES: readonly { value: OrderRationaleRule; labelKey: string; descKey: string }[] = [
  { value: 'off', labelKey: 'settings:orderRationale.off', descKey: 'settings:orderRationale.offDesc' },
  { value: 'optional', labelKey: 'settings:orderRationale.optional', descKey: 'settings:orderRationale.optionalDesc' },
  { value: 'required', labelKey: 'settings:orderRationale.required', descKey: 'settings:orderRationale.requiredDesc' },
];

/**
 * Whether the agent writes down why it places an order, with real money and in
 * a simulated account. Nothing is drawn until the choice is read, nor on a
 * backend that keeps none: the levels above say when the read failed.
 */
export function OrderRationaleSection() {
  const { t } = useTranslation();
  const headingId = useId();
  const { data } = useTradingPermission();
  if (!data?.rationale_rule || !data.paper_rationale_rule) return null;

  return (
    <section id="order-rationale" aria-labelledby={headingId} className="space-y-2">
      <div className="mx-0.5">
        <h2 id={headingId} className="settings-group-title open-style:label-voice">{t('settings:orderRationale.title')}</h2>
        <p className="settings-group-desc">{t('settings:orderRationale.desc')}</p>
      </div>
      <div className="settings-card">
        <RuleRow label={t('settings:tradingPermission.live')} field="rationale_rule" stored={data.rationale_rule} />
        <RuleRow label={t('settings:tradingPermission.paper')} field="paper_rationale_rule" stored={data.paper_rationale_rule} />
      </div>
    </section>
  );
}

/** One rule. It saves on its own, so neither row waits for the other's. */
function RuleRow({ label, field, stored }: {
  label: string;
  field: 'rationale_rule' | 'paper_rationale_rule';
  stored: OrderRationaleRule;
}) {
  const { t } = useTranslation();
  const { toast } = useToast();
  const labelId = useId();
  const update = useUpdateTradingPermission();
  // The pick on its way is the one drawn, until the server refuses it.
  const sent = update.isPending ? (update.variables as Partial<Record<typeof field, OrderRationaleRule>>) : undefined;
  const value = sent?.[field] ?? stored;
  const save = (rule: OrderRationaleRule) => {
    if (rule === value) return;
    update.mutate(field === 'rationale_rule' ? { rationale_rule: rule } : { paper_rationale_rule: rule }, {
      onError: () => toast({ variant: 'destructive', title: t('common.error'), description: t('settings:orderRationale.saveFailed') }),
    });
  };
  const shown = RULES.find((rule) => rule.value === value);
  return (
    <div className="settings-row">
      <div className="settings-row-text">
        <span id={labelId} className="settings-row-label">{label}</span>
        <p className="settings-row-desc">{shown && t(shown.descKey)}</p>
      </div>
      <div className="settings-row-control">
        <SegmentedControl
          value={value}
          onChange={save}
          labelledBy={labelId}
          options={RULES.map((rule) => ({ value: rule.value, label: t(rule.labelKey) }))}
        />
      </div>
    </div>
  );
}
