import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { clockTime, localDayStart, mediumDate, shortMonthDay } from '@/lib/format';
import './BotTurn.css';

export function BotTimeDivider({ time }: { time: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow(15 * 60_000);
  // Rounded because a day across a DST change is 23 or 25 hours.
  const daysAgo = Math.round((localDayStart(now) - localDayStart(time)) / 86_400_000);
  const date = daysAgo === 0 ? ''
    : daysAgo === 1 ? t('bots:turn.yesterday')
      : new Date(time).getFullYear() === new Date(now).getFullYear() ? shortMonthDay(time, locale) : mediumDate(time, locale);
  const label = [date, clockTime(time, locale)].filter(Boolean).join(' ');
  return (
    <div className="bot-time-divider" role="separator" aria-label={label}>
      <time dateTime={new Date(time).toISOString()}>{label}</time>
    </div>
  );
}
