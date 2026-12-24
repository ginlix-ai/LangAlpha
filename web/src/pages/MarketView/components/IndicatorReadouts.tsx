import { useSyncExternalStore, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { EyeOff } from 'lucide-react';
import { MA_CONFIGS } from '../utils/chartConstants';
import { type ChartIndicators, formatAverages } from '../utils/chartIndicators';

export function IndicatorReadouts({ indicators, decimals, periods, period, trigger, hideMa, hideRsi }: {
  indicators: ChartIndicators;
  decimals: number;
  periods: number[];
  period: number | null;
  trigger: RefObject<HTMLButtonElement | null>;
  hideMa: (period: number) => void;
  hideRsi: () => void;
}) {
  const { t } = useTranslation();
  const { prices, rsiValue } = useSyncExternalStore(indicators.values.subscribe, indicators.values.get);
  const maValues = formatAverages(prices, decimals);
  function indicatorReadout(name: string, value: string, color: string, hide: () => void) {
    const title = t('marketView:chart.hideIndicator', { name });
    return (
      <button key={name} type="button" className="indicator-item tap-target" title={title} aria-label={`${title}: ${value}`}
        onClick={({ currentTarget }) => {
          if (document.activeElement === currentTarget) {
            const next = currentTarget.nextElementSibling ?? currentTarget.previousElementSibling;
            (next instanceof HTMLButtonElement ? next : trigger.current)?.focus();
          }
          hide();
        }}>
        <span className="indicator-color" style={{ color }}><EyeOff size={12} /></span>
        {name}: {value}
      </button>
    );
  }

  return (
    <>
      {MA_CONFIGS.filter(({ period }) => periods.includes(period)).map(({ period, color, label }) =>
        indicatorReadout(label, maValues[period] ?? '\u2014', color, () => hideMa(period))
      )}
      {period != null && indicatorReadout(`RSI (${period})`, rsiValue ?? '\u2014', 'var(--color-accent-primary)', hideRsi)}
    </>
  );
}
