import React from 'react';
import { useTranslation } from 'react-i18next';
import { Select } from '@/components/ui/select';
import { useLocale } from '@/hooks/useLocale';
import { DEFAULT_PAID_LIMIT } from './protocol';

/** The daily limits offered, in credits. */
const LIMITS: readonly number[] = [DEFAULT_PAID_LIMIT, 500, 1000, 5000];

/** The most a page may spend on paid data in a day. */
export function PaidLimitSelect({ value, onChange, disabled }: {
  value: number;
  onChange: (credits: number) => void;
  disabled?: boolean;
}): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const shown = LIMITS.includes(value) ? LIMITS : [...LIMITS, value].sort((a, b) => a - b);
  return (
    <Select
      // Grown for a finger rather than given .tap-target, whose box a native select cannot carry.
      className="shrink-0 pointer-coarse:[&>select]:min-h-11"
      style={{ height: 28, fontSize: 12 }}
      aria-label={t('appBridge.paidLimit')}
      value={value}
      disabled={disabled}
      onChange={(e) => onChange(Number(e.target.value))}
    >
      {shown.map((credits) => (
        <option key={credits} value={credits}>{t('appBridge.paidUpTo', { credits: credits.toLocaleString(locale) })}</option>
      ))}
    </Select>
  );
}
